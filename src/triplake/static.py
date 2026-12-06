"""Static vehicle attributes: two messy Excel files → one clean vehicle table.

Problems handled (all found during profiling):
- The two files name the powertrain column differently ('Vehicle Type' vs 'EngineType').
- 'NO DATA' is used as a null sentinel everywhere.
- Engine strings come in ~70 spellings ('4-FI 2.0L T/C', 'V6 3.5L', 'H-4 2.0 L/122',
  '2.3L Gasoline I4', '3.0L 6cyl 4A', 'ELECTRIC' …) → parsed into cylinders,
  displacement, aspiration and fuel-system fields.
- Transmission strings vary in case and wording → type + gear count.
- Unexpected Drive Wheels values (anything but FWD/RWD/AWD/4WD) → nulled + flagged
  (a guard: none in the current files).

The output keeps the raw strings next to the parsed fields for lineage.
Problems are recorded in `dq_flags`, never silently fixed or dropped.
"""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from . import config

POWERTRAINS = {"ICE", "HEV", "PHEV", "EV"}
COMBUSTION_POWERTRAINS = {"ICE", "HEV", "PHEV"}  # have an engine, so a displacement
ELECTRIFIED_POWERTRAINS = {"HEV", "PHEV", "EV"}
PLUG_IN_POWERTRAINS = {"PHEV", "EV"}

# Fuel systems each powertrain may have. ICE lists what it *is* (not what it isn't),
# so a new fuel type from the parser gets flagged instead of slipping through.
ALLOWED_FUEL_SYSTEMS = {
    "EV": {"ELECTRIC"},
    "HEV": {"GAS/ELECTRIC"},
    "PHEV": {"GAS/ELECTRIC"},
    "ICE": {"GASOLINE", "DIESEL", "FLEX"},
}

VALID_DRIVE_WHEELS = {"FWD", "RWD", "AWD", "4WD"}

# Values the spreadsheets use to mean "missing" (compared after .strip().upper()).
NULL_SENTINELS = {"", "NO DATA", "NAN", "N/A"}

# Both files' headers → one set of names. Each file has only one of the two
# powertrain columns, so both can map to the same name.
NULLABLE_INT_COLUMNS = {"cylinders": "Int64", "gears": "Int64", "weight_lb": "Int64"}

STATIC_COLUMN_RENAMES = {
    "Vehicle Type": "powertrain_raw",
    "EngineType": "powertrain_raw",
    "VehId": "veh_id",
    "Vehicle Class": "vehicle_class_raw",
    "Engine Configuration & Displacement": "engine_raw",
    "Transmission": "transmission_raw",
    "Drive Wheels": "drive_wheels_raw",
    "Generalized_Weight": "weight_raw",
}

# Engine-string patterns, matched against the UPPERCASED string.
DISPLACEMENT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*L\b")  # '2.0L', '2.0 L/122'
CYLINDER_RES = (  # tried in order; the first match wins
    re.compile(r"^(\d{1,2})-"),  # '4-FI 2.0L'      leading count
    re.compile(r"(?:^|\s)[VIH]-?(\d{1,2})\b"),  # 'V6', 'I-4', 'H-4'  layout + count
    re.compile(r"(\d{1,2})CYL"),  # '3.0L 6CYL 4A'   spelled out
)
GEARS_RE = re.compile(r"(\d+)-SP")  # '6-SP ECT AUTOMATIC'

EMPTY_ENGINE = {"cylinders": None, "displacement_l": None, "aspiration": None, "fuel_system": None}


def _none_if_missing(value) -> str | None:
    """The stripped string, or None for NaN and the files' missing-value markers."""
    if pd.isna(value):
        return None
    text = str(value).strip()
    if text.upper() in NULL_SENTINELS:
        return None
    return text


# ---- Engine strings --------------------------------------------------------------


def parse_engine(raw: str | None) -> dict:
    """Parse a free-text engine description into structured fields."""
    text = _none_if_missing(raw)
    if text is None:
        return dict(EMPTY_ENGINE)
    engine = text.upper()
    if engine == "ELECTRIC":
        return {**EMPTY_ENGINE, "fuel_system": "ELECTRIC"}
    return {
        "cylinders": _parse_cylinders(engine),
        "displacement_l": _parse_displacement(engine),
        "aspiration": _parse_aspiration(engine),
        "fuel_system": _parse_fuel_system(engine),
    }


def _parse_cylinders(engine: str) -> int | None:
    for pattern in CYLINDER_RES:
        match = pattern.search(engine)
        if match:
            return int(match.group(1))
    return None


def _parse_displacement(engine: str) -> float | None:
    match = DISPLACEMENT_RE.search(engine)
    if not match:
        return None
    return float(match.group(1))


def _parse_aspiration(engine: str) -> str:
    if "T/C" in engine:
        return "TURBO"
    if "S/C" in engine:
        return "SUPERCHARGED"
    return "NATURAL"


def _parse_fuel_system(engine: str) -> str:
    if "GAS/ELEC" in engine:
        return "GAS/ELECTRIC"
    if "DSL" in engine:
        return "DIESEL"
    if "FLEX" in engine:
        return "FLEX"
    return "GASOLINE"


# ---- Transmission strings --------------------------------------------------------


def parse_transmission(raw: str | None) -> dict:
    """Parse a free-text transmission description into type + gear count."""
    text = _none_if_missing(raw)
    if text is None:
        return {"transmission_type": None, "gears": None}
    transmission = text.upper()
    return {
        "transmission_type": _parse_transmission_type(transmission),
        "gears": _parse_gears(transmission),
    }


def _parse_transmission_type(transmission: str) -> str | None:
    # CVT first: 'AUTOMATIC/CVT' is a CVT, not a conventional automatic.
    if "CVT" in transmission:
        return "CVT"
    if "MANUAL" in transmission:
        return "MANUAL"
    if "AUTOMATIC" in transmission:
        return "AUTOMATIC"
    return None


def _parse_gears(transmission: str) -> int | None:
    match = GEARS_RE.search(transmission)
    if not match:
        return None
    return int(match.group(1))


# ---- Data-quality checks: each returns a flag string, or None if the row is fine ----


def check_powertrain_consistency(powertrain: str | None, fuel_system: str | None) -> str | None:
    """Flag a powertrain label that contradicts the fuel system parsed from the engine string.

    The powertrain column ('ICE', 'HEV', 'PHEV', 'EV') and the engine string are
    entered separately in the source spreadsheets, so they can contradict each
    other. Return a DQ flag string when they disagree, otherwise None.

    Inputs
        powertrain   one of 'ICE', 'HEV', 'PHEV', 'EV', or None (already flagged elsewhere)
        fuel_system  one of 'GASOLINE', 'DIESEL', 'FLEX', 'GAS/ELECTRIC', 'ELECTRIC',
                     or None (engine string missing / unparseable)

    Rules
        EV          -> fuel_system must be 'ELECTRIC'
        HEV, PHEV   -> fuel_system must be 'GAS/ELECTRIC'
        ICE         -> fuel_system must be 'GASOLINE', 'DIESEL' or 'FLEX'
        If either input is None we can't judge -> return None (no flag).
    The rules live in ALLOWED_FUEL_SYSTEMS at the top of this module.

    Output format for a mismatch:  'powertrain_mismatch:<powertrain>/<fuel_system>'
        e.g. check_powertrain_consistency('HEV', 'GASOLINE') -> 'powertrain_mismatch:HEV/GASOLINE'
    """
    if powertrain is None or fuel_system is None:
        return None
    allowed = ALLOWED_FUEL_SYSTEMS.get(powertrain, set())

    return None if fuel_system in allowed else f"powertrain_mismatch:{powertrain}/{fuel_system}"


def _check_displacement_parsed(powertrain: str | None, engine_raw, displacement_l) -> str | None:
    """A combustion engine with an engine string should always yield a displacement."""
    has_engine_text = _none_if_missing(engine_raw) is not None
    is_unparsed = displacement_l is None and has_engine_text
    if powertrain in COMBUSTION_POWERTRAINS and is_unparsed:
        return "unparsed_displacement"
    return None


# ---- Field cleaners: each returns (clean value, flag or None) --------------------


def _clean_powertrain(raw) -> tuple[str | None, str | None]:
    powertrain = (_none_if_missing(raw) or "").upper()
    if powertrain not in POWERTRAINS:
        return None, f"unknown_powertrain:{raw}"
    return powertrain, None


def _clean_drive_wheels(raw) -> tuple[str | None, str | None]:
    drive_wheels = _none_if_missing(raw)
    if drive_wheels is None:
        return None, None
    if drive_wheels.upper() not in VALID_DRIVE_WHEELS:
        return None, f"invalid_drive_wheels:{drive_wheels}"
    return drive_wheels.upper(), None


def _clean_weight(raw) -> tuple[int | None, str | None]:
    weight = _none_if_missing(raw)
    if weight is None:
        return None, None
    try:
        return int(float(weight)), None
    except ValueError:
        return None, f"invalid_weight:{weight}"


# ---- Bronze → silver -------------------------------------------------------------


def load_raw() -> pd.DataFrame:
    """Read both Excel files and stack them with unified column names (bronze)."""
    sheets = [_read_static_file(path) for path in config.STATIC_FILES.values()]
    stacked = pd.concat(sheets, ignore_index=True)
    stacked["veh_id"] = stacked["veh_id"].astype(int)
    return stacked


def _read_static_file(path: Path) -> pd.DataFrame:
    sheet = pd.read_excel(path, dtype=str).rename(columns=STATIC_COLUMN_RENAMES)
    sheet["source_file"] = path.name
    return sheet


def clean(raw: pd.DataFrame) -> pd.DataFrame:
    """Bronze vehicle rows → silver vehicle table (one row per veh_id)."""
    vehicles = pd.DataFrame([_clean_row(row) for row in raw.itertuples(index=False)])
    _check_unique_veh_ids(vehicles)
    # A single None turns a pandas int column into floats (4 -> 4.0); "Int64" keeps
    # them integers with a real null, so Parquet and SQL see BIGINT, not DOUBLE.
    vehicles = vehicles.astype(NULLABLE_INT_COLUMNS)
    return vehicles.sort_values("veh_id").reset_index(drop=True)


def _clean_row(row) -> dict:
    """One raw spreadsheet row → one silver vehicle row."""
    powertrain, powertrain_flag = _clean_powertrain(row.powertrain_raw)
    drive_wheels, drive_wheels_flag = _clean_drive_wheels(row.drive_wheels_raw)
    weight_lb, weight_flag = _clean_weight(row.weight_raw)
    engine = parse_engine(row.engine_raw)
    flags = [
        powertrain_flag,
        drive_wheels_flag,
        weight_flag,
        _check_displacement_parsed(powertrain, row.engine_raw, engine["displacement_l"]),
        check_powertrain_consistency(powertrain, engine["fuel_system"]),
    ]
    return {
        "veh_id": int(row.veh_id),
        "powertrain": powertrain,
        "is_electrified": powertrain in ELECTRIFIED_POWERTRAINS,
        "has_plug": powertrain in PLUG_IN_POWERTRAINS,
        "vehicle_class": _none_if_missing(row.vehicle_class_raw),
        **engine,
        **parse_transmission(row.transmission_raw),
        "drive_wheels": drive_wheels,
        "weight_lb": weight_lb,
        "engine_raw": _none_if_missing(row.engine_raw),
        "transmission_raw": _none_if_missing(row.transmission_raw),
        "source_file": row.source_file,
        "dq_flags": _join_flags(flags),
    }


def _join_flags(flags: list[str | None]) -> str | None:
    raised = [flag for flag in flags if flag]
    return ";".join(raised) or None


def _check_unique_veh_ids(vehicles: pd.DataFrame) -> None:
    """Fail instead of guessing if a vehicle appears in both static files."""
    is_duplicate = vehicles["veh_id"].duplicated(keep=False)
    if is_duplicate.any():
        duplicate_ids = sorted(vehicles.loc[is_duplicate, "veh_id"].unique())
        raise ValueError(f"duplicate veh_id across static files: {duplicate_ids}")


def load_vehicles() -> pd.DataFrame:
    return clean(load_raw())


def write() -> pd.DataFrame:
    """Save bronze + silver vehicle tables to the lake as Parquet; return the silver one."""
    raw = load_raw()
    vehicles = clean(raw)
    _write_vehicles_parquet(raw, config.BRONZE_VEHICLES)
    _write_vehicles_parquet(vehicles, config.SILVER_VEHICLES)
    return vehicles


def _write_vehicles_parquet(table: pd.DataFrame, folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    table.to_parquet(folder / "vehicles.parquet", index=False)


if __name__ == "__main__":
    print(f"{len(write())} vehicles written to bronze and silver")
