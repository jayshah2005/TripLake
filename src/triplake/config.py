"""TripLake central configuration.

Every setting has a safe local default so the whole pipeline runs with no
cloud credentials at all (local ./lake, local Docker Postgres).
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")


def _path_from_env(env_var: str, default: Path) -> Path:
    value = os.getenv(env_var)
    if not value:
        return default
    return Path(value).expanduser().resolve()


def _int_from_env(env_var: str) -> int | None:
    value = os.getenv(env_var)
    if not value:
        return None
    return int(value)


# ---- Source data -----------------------------------------------------------------
# Naming rule: "TripLake" is our project; "VED" (Vehicle Energy Dataset) is the
# upstream dataset. The VED_* names below are the publisher's file names, kept
# exactly as delivered so a fresh download of the dataset works with no renaming.
DATA_DIR = _path_from_env("TRIPLAKE_DATA_DIR", ROOT / "Data")
DYNAMIC_ARCHIVES = sorted(DATA_DIR.glob("VED_DynamicData_Part*.7z"))
STATIC_FILES = {
    "ICE&HEV": DATA_DIR / "VED_Static_Data_ICE&HEV.xlsx",
    "PHEV&EV": DATA_DIR / "VED_Static_Data_PHEV&EV.xlsx",
}

# ---- Lake layout (medallion) -------------------------------------------------
# Constant names mirror the folder names: GOLD_TRIP_FEATURES -> gold/trip_features
LAKE = _path_from_env("TRIPLAKE_LAKE_DIR", ROOT / "lake")
LANDING = LAKE / "landing" / "csv"  # extracted raw weekly CSVs
META = LAKE / "_meta"  # raw counts, DQ results, perf logs
BRONZE_SIGNALS = LAKE / "bronze" / "signals"
BRONZE_VEHICLES = LAKE / "bronze" / "vehicles"
SILVER_SIGNALS = LAKE / "silver" / "signals"
SILVER_QUARANTINE = LAKE / "silver" / "quarantine"
SILVER_VEHICLES = LAKE / "silver" / "vehicles"
GOLD = LAKE / "gold"
GOLD_TRIP_FEATURES = GOLD / "trip_features"
GOLD_TRIP_ROUTES = GOLD / "trip_routes"
GOLD_TRIP_EVENTS = GOLD / "trip_events"
GOLD_DAILY_WEATHER = GOLD / "daily_weather"

# ---- Warehouse (PostgreSQL + PostGIS) -------------------------------------------
# Matches docker-compose.yml (the local Docker container).
PG_DSN = os.getenv("PG_DSN", "postgresql://triplake:triplake@localhost:5432/triplake")
PG_SCHEMAS = ("staging", "dw", "app")

# ---- Run scope -----------------------------------------------------------------
# Process only the first N weekly files for quick dev runs; None = all 54 weeks.
MAX_WEEKS = _int_from_env("TRIPLAKE_MAX_WEEKS")

# ---- Domain constants ------------------------------------------------------------
# DayNum 1.0 == 2017-11-01 00:00 local time (VED README). DayNum is constant
# within a trip (verified), i.e. it is the trip start; Timestamp(ms) is the
# offset from trip start. Timestamps are kept as naive local wall-clock time
# (Spark session TZ is pinned to UTC so nothing gets shifted).
REFERENCE_DATE = datetime(2017, 11, 1)

STOICHIOMETRIC_AIR_FUEL_RATIO = 14.7  # grams of air per gram of gasoline
GASOLINE_DENSITY_G_PER_L = 745.0
GAS_PRICE_USD_PER_L = 0.75  # ~US$2.85/gal, Michigan average 2018
MAX_INTEGRATION_GAP_S = 10.0  # don't integrate across logger gaps longer than this
HARSH_BRAKE_MS2 = -3.0
HARSH_ACCEL_MS2 = 2.5
# VED rows are sample-and-hold: speed updates every ~1.1 s, rows arrive every 0.1-1 s with
# the last speed repeated. Acceleration is measured between REAL speed updates 1-3 s apart,
# not against the previous row (~85% of harsh accelerations were artifacts; see
# docs/data_quality.md and sql/spark/trip_steps.sql).
ACCEL_LOOKBACK_MIN_MS = 1_000  # safeguard: only 0.5% of real updates are < 1 s apart
ACCEL_LOOKBACK_MAX_MS = 3_000  # no update in the window -> unknown (NULL)
MAX_PLAUSIBLE_ACCEL_MS2 = 10.0  # ~1 g; beyond this a speed jump is a sensor glitch, not driving
MIN_DISTANCE_FOR_RATIOS_KM = 0.5  # per-100 km ratios of shorter trips are meaningless
OAT_SENSOR_LIMITS_C = (-40.0, 60.0)  # the OAT sensor's range ends: readings AT them are no-value
ROUTE_MAX_POINTS = 150  # downsampled route length stored in app.trip_document.route (PostGIS)

# Silver DQ thresholds. Measured on bronze before choosing; see docs/data_quality.md.
# Absolute engine load is normalised so 100% = full load of a naturally aspirated engine at
# sea level. Turbo/supercharged engines legitimately exceed it (VED: up to 204%).
MAX_ABS_LOAD_PCT_NATURAL = 110.0  # small headroom above 100% for calibration noise
MAX_ABS_LOAD_PCT_BOOSTED = 250.0  # TURBO / SUPERCHARGED
# A traction battery can't gain or lose 10 points of charge between two readings ~1 s apart.
MAX_SOC_STEP_PCT = 10.0


class BoundingBox(NamedTuple):
    lat_min: float
    lat_max: float
    lon_min: float
    lon_max: float


# Ann Arbor, Michigan(ish) bounding box (generous) for GPS sanity checks.
GPS_BBOX = BoundingBox(lat_min=41.5, lat_max=43.5, lon_min=-85.0, lon_max=-82.5)


def ensure_dirs() -> None:
    for folder in (LANDING, META):
        folder.mkdir(parents=True, exist_ok=True)
