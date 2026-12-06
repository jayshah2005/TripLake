# Data dictionary

What each table and column means. Numbers are measured from the data.

## Source: the Vehicle Energy Dataset (VED)
- **Dynamic data:** `Data/VED_DynamicData_Part1.7z` and `Part2.7z` hold **54 weekly CSVs** (`VED_yymmdd_week.csv`, 3.0 GB). That's **22,436,808 readings** from **384 vehicles** over **32,552 trips**, Nov 2017 – Nov 2018, around Ann Arbor, Michigan. Readings arrive every 0.1–1 s while a vehicle is driving.
- **Static data:** `VED_Static_Data_ICE&HEV.xlsx` and `VED_Static_Data_PHEV&EV.xlsx` hold one row per vehicle.
- Background on the dataset: [VED_DATASET.md](VED_DATASET.md).

### Keys and time
- **A trip is identified by `(veh_id, trip_id)`.** Trip numbers repeat across vehicles, so `trip_id` alone is not unique.
- **`day_num`** is the trip's start time, in days, where `1.0` = 2017-11-01 00:00 local time. It is constant within a trip.
- **`offset_ms`** is the milliseconds since the trip started, so it is `0` on the first reading. The longest trip lasts 2.8 h.
- A reading's timestamp is therefore `2017-11-01 + (day_num − 1) days + offset_ms`.

## `bronze/signals`: one row per sensor reading
Partitioned by `week`. The raw header names are mapped in `ingest.RAW_COLUMNS`. The coverage columns show **% of rows where the signal is present**, by powertrain:

| Column | Raw header | Type | Unit | ICE | HEV | PHEV | EV | Notes |
|---|---|---|---|---|---|---|---|---|
| `day_num` | DayNum | double | days | 100 | 100 | 100 | 100 | trip start; see above |
| `veh_id` | VehId | int | — | 100 | 100 | 100 | 100 | joins to `vehicles.veh_id` |
| `trip_id` | Trip | int | — | 100 | 100 | 100 | 100 | unique only together with `veh_id` |
| `offset_ms` | Timestamp(ms) | bigint | ms | 100 | 100 | 100 | 100 | time since trip start |
| `lat`, `lon` | Latitude[deg], Longitude[deg] | double | degrees | 100 | 100 | 100 | 100 | 42.22–42.33 N, 83.80–83.67 W |
| `speed_kmh` | Vehicle Speed[km/h] | double | km/h | 100 | 100 | 100 | 100 | 0–173 |
| `maf_gps` | MAF[g/sec] | double | g/s | 79.2 | 98.6 | 72.4 | 0 | mass air flow, used for fuel estimates |
| `rpm` | Engine RPM[RPM] | double | rpm | 100 | 100 | 100 | 0 | |
| `abs_load_pct` | Absolute Load[%] | double | % | 83.4 | 98.9 | 0 | 0 | max 22,463.5: see [data_quality.md](data_quality.md) |
| `oat_c` | OAT[DegC] | double | °C | 41.5 | 69.8 | 100 | 100 | outside air temperature; −40 to 60 |
| `fuel_rate_lph` | Fuel Rate[L/hr] | double | L/h | 0 | 0 | 27.6 | 0 | |
| `ac_power_kw` | Air Conditioning Power[kW] | double | kW | 0 | 0 | 27.6 | 0 | same quantity as `ac_power_w`, in kW |
| `ac_power_w` | Air Conditioning Power[Watts] | double | W | 0 | 0.2 | 72.4 | 100 | |
| `heater_power_w` | Heater Power[Watts] | double | W | 0 | 0 | 12.4 | 100 | |
| `hv_current_a` | HV Battery Current[A] | double | A | 0 | 0.2 | 100 | 100 | negative = discharging |
| `hv_soc_pct` | HV Battery SOC[%] | double | % | 0 | 0.2 | 100 | 100 | battery state of charge |
| `hv_voltage_v` | HV Battery Voltage[V] | double | V | 0 | 0.2 | 100 | 100 | |
| `stft_b1_pct`, `stft_b2_pct` | Short Term Fuel Trim Bank 1/2[%] | double | % | 89.8 / 40.4 | 90.1 / 11.4 | 26.4 / 26.4 | 0 | engine fuel-mixture corrections |
| `ltft_b1_pct`, `ltft_b2_pct` | Long Term Fuel Trim Bank 1/2[%] | double | % | 80.0 / 30.8 | 83.5 / 4.8 | 0 | 0 | |
| `source_file` | *(lineage)* | string | — | | | | | the CSV the row came from |
| `week` | *(lineage, partition)* | date | — | | | | | week start date, from the file name |
| `ingested_at` | *(lineage)* | timestamp | — | | | | | when the row was written to bronze |

Rows by powertrain: ICE 13.1M · HEV 5.6M · PHEV 3.2M · EV 0.5M.

**What the coverage shows:** combustion signals (MAF, RPM, load, fuel trims) come from ICE and HEV vehicles. Battery signals come from PHEVs and EVs; HEVs report essentially none. Every powertrain reports outside temperature to some extent.

## `silver/signals`: one row per sensor reading, cleaned
Built by `python -m triplake.transform`: **22,436,808 rows, the same as bronze, in every one of the 54 weeks.** Partitioned by `week`, one file per week (459 MB). Columns in order:

| Column | Type | Meaning |
|---|---|---|
| `veh_id`, `trip_id`, `offset_ms` | int, int, bigint | as in bronze; `(veh_id, trip_id, offset_ms)` is unique |
| `trip_start_ts` | timestamp_ntz | trip start, local Ann Arbor wall-clock time (from `day_num`) |
| `event_ts` | timestamp_ntz | the reading's time: `trip_start_ts + offset_ms` |
| `powertrain`, `aspiration` | string | from `silver/vehicles` (LEFT join; NULL if the vehicle is unknown) |
| `lat` … `ltft_b2_pct` | double | the bronze sensor columns, unchanged unless a DQ rule nulled them |
| `ac_power_w` | double | **merged:** `ac_power_w`, or `ac_power_kw × 1000` for PHEVs (`ac_power_kw` is dropped) |
| `source_file` | string | lineage: the CSV the row came from |
| `dt_s` | double | seconds since the previous reading of the trip; NULL on the first (32,552 = one per trip) |
| `accel_ms2` | double | change in speed per second, m/s², between real speed updates 1–3 s apart, carried onto repeated rows (sample-and-hold: see [data_quality.md](data_quality.md)). NULL when unknown (10.1%); 0 after 3 s without a change |
| `soc_change_pct` | double | change in `hv_soc_pct` since the previous reading (NULL without a battery) |
| `is_gap` | boolean | `dt_s` > 10 s (`config.MAX_INTEGRATION_GAP_S`): a logger gap; 38,264 readings |
| `dq_flags` | array<string> | the DQ rules the reading failed; empty if clean. 3,180 readings flagged |
| `week` | date | partition: week start date |

`day_num` and `ingested_at` are not carried over: `trip_start_ts` replaces `day_num`, and `ingested_at` belongs to bronze.

## `silver/quarantine`: one row per (reading, failed rule)
The **original** values of every reading that failed a rule, so nothing nulled in silver is lost. Same columns as `silver/signals` before nulling, with `dq_rule` (string) instead of `dq_flags`. **3,180 rows:** `engine_load_out_of_range` 3,047, `soc_jump` 133, `gps_outside_study_area` 0. Rule definitions: `quality.DQ_RULES` and [data_quality.md](data_quality.md).

## `gold/trip_features`: one row per trip
Built by `python -m triplake.features`. **32,552 trips**, one file. Integrals use the trapezoid rule and skip logger gaps (`is_gap`). Numbers below are from the full build.

| Column | Type | Meaning |
|---|---|---|
| `veh_id`, `trip_id` | int | the trip (primary key together) |
| `powertrain`, `week` | string, date | from silver |
| `start_ts`, `end_ts` | timestamp_ntz | first and last reading |
| `duration_s` | double | `end − start`, seconds |
| `readings` | bigint | silver readings in the trip |
| `distance_km` | double | ∫ speed dt. Fleet total 167,954 km; median trip ~4 km |
| `max_speed_kmh` | double | |
| `idle_s` | double | time standing with the engine running (speed 0, RPM > 0); steps across a logger gap (> 10 s) are not counted |
| `fuel_l` | double | ∫ MAF dt ÷ (14.7 × 745 g/L). NULL without MAF (EVs) |
| `energy_kwh` | double | −∫ V·I dt ÷ 3.6 M; net battery energy used (regen subtracted). NULL without battery data |
| `harsh_brakes`, `harsh_accels` | bigint | harsh **events** (≤ −3.0 / ≥ +2.5 m/s²) |
| `soc_start_pct`, `soc_end_pct` | double | first and last battery charge recorded |
| `dq_flagged_readings` | bigint | readings with at least one DQ flag |
| `temp_c` | double | that day's fleet outside temperature (`gold/daily_weather`) |
| `fuel_l_per_100km`, `kwh_per_100km`, `harsh_per_100km` | double | per 100 km; NULL for trips under 0.5 km |
| `idle_pct` | double | `idle_s / duration_s × 100` |
| `fuel_cost_usd` | double | `fuel_l × $0.75/L` (Michigan 2018) |

Fleet results (per 100 km):

| Powertrain | Median trip (≥ 0.5 km) | Fleet total (all km ÷ all fuel/energy) |
|---|---|---|
| ICE | 9.5 L | 7.6 L |
| HEV | 5.4 L | 5.5 L |
| PHEV | 2.0 L + 13.1 kWh | 2.1 L + 10.3 kWh |
| EV | 14.5 kWh | 15.7 kWh |

The total is lower for ICE because long highway trips burn the least per km and carry the most distance. HEV battery energy nets to ~0: the battery is recharged by the engine and regen.

## `gold/trip_events`: one row per harsh event
**55,060 events** (28,527 brakes, 26,533 accels). Key `(veh_id, trip_id, event_no)`. Columns: `event_type` ('brake'/'accel'), `powertrain`, `week`, `event_ts` and `offset_ms` (first reading), `duration_s`, `peak_accel_ms2` (most extreme), `speed_kmh`, `lat`, `lon` (at the first reading). An event is a run of consecutive harsh readings of the same type. Median event 0.9 s; 99th-percentile peaks −6.1 / +5.0 m/s². Per 100 km (ICE): 14.9 brakes, 12.8 accels.

## `gold/trip_routes`: one row per trip with a track
**32,549 routes** (3 trips never moved). `veh_id`, `trip_id`, `n_points` (2–150), `route_wkt`: `LINESTRING(lon lat, …)` in WGS 84, loaded into PostGIS as `geography` in `app.trip_document`. Repeated (held) GPS positions are dropped, then every k-th position is kept, plus the last.

## `gold/daily_weather`: one row per day
**375 days**. `date`, `temp_c` (median outside temperature across the fleet, °C; −40/60 sensor extremes excluded), `vehicles` (≥ 3 per day), `readings`. VED has no weather data: the cars are the weather stations.

## `bronze/vehicles` and `silver/vehicles`: one row per vehicle
`bronze/vehicles` is the two spreadsheets stacked, with unified column names (`*_raw`) and a `source_file` column. `silver/vehicles` is the cleaned table built by `static.clean()`:

| Column | Type | Meaning | Filled |
|---|---|---|---|
| `veh_id` | bigint | vehicle id (primary key) | 384 / 384 |
| `powertrain` | string | `ICE` (264), `HEV` (93), `PHEV` (24), `EV` (3) | 384 |
| `is_electrified` | bool | HEV, PHEV or EV | 384 |
| `has_plug` | bool | PHEV or EV | 384 |
| `vehicle_class` | string | `Car`, `SUV` | 32 |
| `cylinders` | bigint | parsed from the engine string | 380 of 381 combustion vehicles |
| `displacement_l` | double | engine size in litres, parsed from the engine string | 381 of 381 combustion vehicles |
| `aspiration` | string | `NATURAL`, `TURBO`, `SUPERCHARGED` | 381 combustion vehicles |
| `fuel_system` | string | `GASOLINE`, `DIESEL`, `FLEX`, `GAS/ELECTRIC`, `ELECTRIC` | 384 |
| `transmission_type` | string | `AUTOMATIC` (49), `CVT` (39), `MANUAL` (7) | 95 |
| `gears` | bigint | gear count, when the string gives one | 47 |
| `drive_wheels` | string | `FWD` | 27 |
| `weight_lb` | bigint | generalised weight, 2,000–6,500 lb | 368 |
| `engine_raw`, `transmission_raw` | string | the original strings, kept for lineage | |
| `source_file` | string | which spreadsheet the row came from | 384 |
| `dq_flags` | string | `;`-separated data-quality flags; NULL if clean | 0 flagged |

The spreadsheets are **sparse**: most vehicles have no class, transmission or drive-wheel information (`NO DATA`). Analyses that rely on these columns cover only a subset of the fleet.

## Warehouse (Postgres `triplake` database, built by `python -m triplake.warehouse`)
`staging.*` holds the lake tables as they are (`trip`, `harsh_event`, `weather`, `vehicle`, `trip_route`: only the columns the warehouse uses). `dw` is the star schema and `app` the trip documents; full column lists and rules are in `sql/ddl/`.

| Table | Grain | Key | Rows | Notes |
|---|---|---|---|---|
| `dw.dim_date` | one day, 2017-11-01 … 2018-11-30 | `date_key` = yyyymmdd | 395 | year, quarter, month, ISO weekday, `is_weekend`, meteorological `season`, US federal `holiday_name` / `is_holiday` |
| `dw.dim_hour` | one hour of the day | `hour_key` = 0–23 | 24 | `daypart` (night < 6, morning < 10, midday < 15, afternoon < 19, evening), `is_rush_hour` (7, 8, 16, 17) |
| `dw.dim_temp_band` | one temperature band | `temp_band_key` 1 (coldest) … 6 | 6 | `temp_range` NUMRANGE, half-open, non-overlapping (EXCLUDE constraint) |
| `dw.dim_vehicle` | one vehicle (SCD Type 1) | `vehicle_key` (identity); natural key `veh_id` | 384 | the `silver/vehicles` attributes; `displacement_l` NUMERIC(3,1); `updated_at` = last real change |
| `dw.fact_trip` | one trip | `trip_key` (identity); natural key (`veh_id`, `trip_id`) | 32,552 | FKs to all four dimensions (by start date / start hour / the day's temperature); the `gold/trip_features` measures; SOC NUMERIC(5,2), cost NUMERIC(8,2); no stored ratios |
| `dw.fact_harsh_event` | one harsh event | `event_key` (identity); natural key (`veh_id`, `trip_id`, `event_no`) | 55,060 | FKs to vehicle, date, hour; `peak_accel_ms2` sign must match `event_type` |
| `app.trip_document` | one trip | (`veh_id`, `trip_id`) | 32,552 | `doc` JSONB: `doc_version`, `vehicle`, `trip`, `signals`, `events` (array). A signal the powertrain doesn't record is an **absent key**, not null. `route` geography(LineString, 4326), ≤ 150 points, NULL for 3 trips. GiST index on `route` |
| `app.harsh_event_point` | one harsh event | (`veh_id`, `trip_id`, `event_no`) | 55,060 | `event_type`, `event_ts`, `speed_kmh`, `location` geography(Point, 4326); FK to `app.trip_document` ON DELETE CASCADE; GiST index on `location` |
| `dw.mv_winter_penalty` | powertrain × temperature band | (`powertrain`, `temp_band_key`) | 22 | median trip L/100 km and (EV, PHEV) kWh/100 km, trips ≥ 0.5 km; refreshed after each load |
