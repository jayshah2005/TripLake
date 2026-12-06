"""The static-data parsers (static.parse_engine, static.parse_transmission).

The vehicle tables spell engines and transmissions about 70 different ways. Each case is a
real string from the files and what it must decode to. Types matter: cylinders is an int,
displacement_l a float (2.0, not "2.0"), and anything unknown is None, never a guess.
"""

import pytest

from triplake import static

pytestmark = pytest.mark.static

ENGINE_CASES = [
    # (raw string, expected dict)
    (
        "4-FI 2.0L T/C",
        {"cylinders": 4, "displacement_l": 2.0, "aspiration": "TURBO", "fuel_system": "GASOLINE"},
    ),
    (  # two-digit cylinder count
        "10-FI 6.8L",
        {
            "cylinders": 10,
            "displacement_l": 6.8,
            "aspiration": "NATURAL",
            "fuel_system": "GASOLINE",
        },
    ),
    (  # layout code at the END of the string, not the start
        "2.3L Gasoline I4",
        {"cylinders": 4, "displacement_l": 2.3, "aspiration": "NATURAL", "fuel_system": "GASOLINE"},
    ),
    (  # no cylinder count anywhere -> None, not a guess
        "2.4L",
        {
            "cylinders": None,
            "displacement_l": 2.4,
            "aspiration": "NATURAL",
            "fuel_system": "GASOLINE",
        },
    ),
    (
        "I4 2.4L Flex Fuel",
        {"cylinders": 4, "displacement_l": 2.4, "aspiration": "NATURAL", "fuel_system": "FLEX"},
    ),
    (  # 'S/C' = supercharged; 'GAS' alone is still plain gasoline
        "4-FI S/C 1.8L GAS",
        {
            "cylinders": 4,
            "displacement_l": 1.8,
            "aspiration": "SUPERCHARGED",
            "fuel_system": "GASOLINE",
        },
    ),
    (  # EVs have no engine: only the fuel system is known
        "ELECTRIC",
        {"cylinders": None, "displacement_l": None, "aspiration": None, "fuel_system": "ELECTRIC"},
    ),
    (  # null sentinel -> every field None
        "NO DATA",
        {"cylinders": None, "displacement_l": None, "aspiration": None, "fuel_system": None},
    ),
    # ---- other layouts: H-4, 6cyl, diesel, hybrid ------------------------------------
    (
        "H-4 2.0 L/122",
        {"cylinders": 4, "displacement_l": 2.0, "aspiration": "NATURAL", "fuel_system": "GASOLINE"},
    ),
    (
        "3.0L 6cyl 4A",
        {"cylinders": 6, "displacement_l": 3.0, "aspiration": "NATURAL", "fuel_system": "GASOLINE"},
    ),
    (
        "8-DSL 6.7L T/C",
        {"cylinders": 8, "displacement_l": 6.7, "aspiration": "TURBO", "fuel_system": "DIESEL"},
    ),
    (
        "4-GAS/ELECTRIC 1.8L",
        {
            "cylinders": 4,
            "displacement_l": 1.8,
            "aspiration": "NATURAL",
            "fuel_system": "GAS/ELECTRIC",
        },
    ),
]

TRANSMISSION_CASES = [
    ("5-SP MANUAL", {"transmission_type": "MANUAL", "gears": 5}),
    ("6-SP ECT AUTOMATIC", {"transmission_type": "AUTOMATIC", "gears": 6}),
    ("Automatic", {"transmission_type": "AUTOMATIC", "gears": None}),  # mixed case
    ("FULL TIME 4WD MANUAL", {"transmission_type": "MANUAL", "gears": None}),  # '4WD' isn't gears
    ("NO DATA", {"transmission_type": None, "gears": None}),
    (None, {"transmission_type": None, "gears": None}),
    (
        "AUTOMATIC/CVT",
        {"transmission_type": "CVT", "gears": None},
    ),
]


@pytest.mark.parametrize("raw, expected", ENGINE_CASES)
def test_parse_engine(raw, expected):
    assert static.parse_engine(raw) == expected


@pytest.mark.parametrize("raw, expected", TRANSMISSION_CASES)
def test_parse_transmission(raw, expected):
    assert static.parse_transmission(raw) == expected
