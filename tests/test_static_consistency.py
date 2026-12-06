"""static.check_powertrain_consistency(): powertrain vs fuel system."""

import pytest

from triplake import static

pytestmark = pytest.mark.static


@pytest.mark.parametrize(
    "powertrain, fuel_system, expected",
    [
        ("ICE", "GASOLINE", None),
        ("ICE", "DIESEL", None),
        ("ICE", "FLEX", None),
        ("ICE", "GAS/ELECTRIC", "powertrain_mismatch:ICE/GAS/ELECTRIC"),
        ("ICE", "ELECTRIC", "powertrain_mismatch:ICE/ELECTRIC"),
        ("HEV", "GAS/ELECTRIC", None),
        ("HEV", "GASOLINE", "powertrain_mismatch:HEV/GASOLINE"),
        ("PHEV", "GAS/ELECTRIC", None),
        ("PHEV", "ELECTRIC", "powertrain_mismatch:PHEV/ELECTRIC"),
        ("EV", "ELECTRIC", None),
        ("EV", "GAS/ELECTRIC", "powertrain_mismatch:EV/GAS/ELECTRIC"),
        ("EV", None, None),
        (None, "GASOLINE", None),
        (None, None, None),
    ],
)
def test_consistency_rules(powertrain, fuel_system, expected):
    assert static.check_powertrain_consistency(powertrain, fuel_system) == expected


def test_real_vehicle_file_has_no_mismatches():
    """Profiling showed the real data is consistent; the rule should agree."""
    vehicles = static.load_vehicles()
    has_mismatch = vehicles["dq_flags"].fillna("").str.contains("powertrain_mismatch")
    flagged = vehicles[has_mismatch]
    assert flagged.empty, flagged[["veh_id", "powertrain", "fuel_system", "dq_flags"]]
