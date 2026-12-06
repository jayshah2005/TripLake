# Data quality

The problems found in the VED data, and what the pipeline does about each one. **The rule: never silently fix or drop data.** Problems are recorded (as `dq_flags`, or a row in quarantine with a reason) so that every decision can be audited. In silver, a reading that fails a rule is **kept**: only the bad values are set to NULL and the rule is listed in `dq_flags`; the original row goes to `silver/quarantine` with `dq_rule`. Thresholds were chosen after profiling bronze, and the counts below are from that profiling (Dec 4).

## Sensor readings (dynamic data)
| Issue | Evidence | Handling | Where |
|---|---|---|---|
| Missing values are written as the text `NaN` | Every data row contains `NaN`; no field is ever empty | Read as SQL `NULL` in bronze, so `AVG`/`MAX` ignore them instead of returning NaN | `ingest.MISSING_VALUE_MARKER` |
| Impossible engine load | `abs_load_pct` reaches **22,463.5%** on a naturally aspirated engine. But 23,611 of the 29,219 readings above 100% are **turbocharged** engines, where >100% is normal (max 204%) | Silver rule `engine_load_out_of_range`: ceiling 110% for natural, 250% for turbo/supercharged (`config.MAX_ABS_LOAD_PCT_*`). A plain 0–100% rule would have flagged 29,219 readings; this one flags about 3,047 | silver |
| Battery charge drops to 0% then jumps (e.g. to 72%) | 856,070 PHEV readings show SOC = 0 with voltage > 0, but almost all are real: a depleted PHEV battery reads 0% while the car drives on its engine (of 1,568 zero runs, only 9 start with a drop from >10%). Also: 358 readings of 100.00003% are float noise, not errors | Silver rule `soc_jump`: charge changes by > 10 points between two readings that aren't separated by a logger gap (`config.MAX_SOC_STEP_PCT`). Flags about 133 readings. The planned "SOC = 0 while voltage > 0" rule was dropped: it would have flagged 856,070 valid readings | silver |
| GPS points outside the study area | 0 readings outside `config.GPS_BBOX` | Silver rule `gps_outside_study_area`, kept as a guard for new data | silver |
| Logger gaps inside a trip | 38,264 steps longer than 10 s (median step 0.6 s; longest 2 h) | Silver column `is_gap`; gold doesn't integrate distance, fuel or energy across them, or count them as idle time (`config.MAX_INTEGRATION_GAP_S`) | silver (flag), gold (use) |
| Sample-and-hold rows | A row is written whenever **any** sensor updates; the others repeat their last value. Speed updates every ~1.1 s (1 in 10 gaps ≥ 3 s), GPS every ~5 s, but rows arrive every 0.1–1 s. Acceleration against the previous row divided a speed change by the time since a **copy**: 99.9th percentile 39 m/s² (4 g) | `accel_ms2` is measured between **real speed updates** 1–3 s apart and carried onto the held rows; NULL when unknown (10.1% of readings: no update 1–3 s earlier, missing speed, or after a gap). Routes drop repeated GPS positions | silver (`trip_steps.sql`), gold (routes) |
| How much the timing fix mattered | Tested on 4 weeks, then the full year. A first fix (last *row* 1–3 s back) still used held copies as the reference: ~85% of its harsh accelerations were artifacts (e.g. 6 km/h held 3.4 s, then 26 km/h → "4.6 m/s²") | Full year, events: accels 98,741 → **26,533**, brakes 45,350 → **28,527**; ICE accels per 100 km 64.9 → 12.8; 99th-percentile accel peak 8.6 → 5.0 m/s²; median event 0 s → 0.9 s. Brakes reach −6.1 m/s² (1st percentile): real emergency stops are kept | gold |
| Implausible acceleration | Some speed steps still give > 10 m/s² (~1 g) | Not counted as a harsh event (`config.MAX_PLAUSIBLE_ACCEL_MS2`); the value stays in silver | gold (`harsh_events.sql`) |
| `oat_c` hits exactly −40 °C and 60 °C | 1,441 and 1,460 readings: the ends of the sensor's range, i.e. no real value | Excluded from the daily weather (`config.OAT_SENSOR_LIMITS_C`); the daily value is the fleet **median**, robust to a few faulty sensors. Monthly medians are realistic for Michigan (−2 °C Feb, 27 °C Jul) | gold |
| Battery data on hybrids (HEV) | Only 0.2% of HEV readings have voltage/current | HEV `energy_kwh` is near zero/NULL and not meaningful; don't compare HEVs on energy | noted (gold) |
| Two AC power columns | `ac_power_kw` (PHEV) and `ac_power_w`; never both filled on one row | Merged into `ac_power_w` (kW × 1000) in silver | silver |
| Negative time offsets | 4 trips (2,702 readings) have `Timestamp(ms)` < 0, one from −1,658,400 ms (−27.6 min). Found when the warehouse's `CHECK (offset_ms >= 0)` rejected 8 harsh events | Kept: timestamps, order and durations are consistent. The pipeline orders by offset and never assumes it starts at 0; the CHECK was dropped | warehouse |
| Floating-point noise at a limit | SOC 100.000031 % (3 PHEV trips); 914.0000000000003 s of idle in a 914 s trip. Both rejected by warehouse CHECKs | SOC stored as `NUMERIC(5,2)` (rounds to 100.00); the idle check allows 1 ms | warehouse |
| Trips with no speed at all | 7 trips: `distance_km` and `max_speed_kmh` are NULL | Nullable in `fact_trip`; ratios skip them | gold, warehouse |

## Vehicle attributes (static data)
| Issue | Evidence | Handling | Where |
|---|---|---|---|
| Different column names in the two files | `Vehicle Type` vs `EngineType` | One rename map, `static.STATIC_COLUMN_RENAMES` | static |
| `NO DATA` used as a placeholder | Throughout both files | Converted to NULL by `static._none_if_missing` | static |
| ~70 spellings of engine strings | `4-FI 2.0L T/C`, `V6 3.5L`, `H-4 2.0 L/122`, … | Parsed into cylinders, displacement, aspiration and fuel system; the raw string is kept | `static.parse_engine` |
| Inconsistent transmission strings | `5-SP Automatic`, `AUTOMATIC/CVT`, … | Parsed into type and gear count; the raw string is kept | `static.parse_transmission` |
| Unexpected drive-wheel values | Guard only: the current files contain just `FWD` and `NO DATA` | Anything other than FWD/RWD/AWD/4WD is nulled and flagged `invalid_drive_wheels` | static |
| Powertrain label contradicts the engine string | Possible because the two are entered separately | Flagged `powertrain_mismatch:<pt>/<fuel>`; currently 0 vehicles flagged | `static.check_powertrain_consistency` |
| 93 hybrids, where the dataset README says 92 | Count of `HEV` rows | Kept; the data is treated as the source of truth | noted |
| A vehicle in both files | Would make `veh_id` ambiguous | The pipeline raises an error instead of guessing; none found | static |
| Mostly empty attributes | Class missing for 352/384 vehicles, transmission for 289, drive wheels for 357 | Kept as NULL; analyses by these attributes cover only part of the fleet | noted |

## Reconciliation results
Rechecked on every build. [Notebook 03](../notebooks/03_results_reconciliation.ipynb) runs the full set of 14 checks, from the raw CSVs to the trip documents.

| Check | Result |
|---|---|
| Raw CSV rows = bronze rows, per week (54 weeks) | ✅ PASS: 22,436,808 = 22,436,808 |
| Silver rows = bronze rows, per week | ✅ PASS: 22,436,808 = 22,436,808 |
| Gold trips = distinct (veh_id, trip_id) in silver | ✅ PASS: 32,552 = 32,552 |
| Harsh events in `trip_events` = sum of the trips' harsh counts | ✅ PASS: 55,060 = 55,060 |
| Postgres staging rows = lake rows, per table | ✅ PASS: 32,552 trips, 55,060 events, 375 days, 384 vehicles |
| `fact_harsh_event` = staged events | ✅ PASS: 55,060 = 55,060 |
| `fact_trip` = staged trips; distance sums equal | ✅ PASS: 32,552 = 32,552; 167,954.4 km = 167,954.4 km |
