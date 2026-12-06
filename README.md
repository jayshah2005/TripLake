# TripLake

An end-to-end data pipeline for vehicle telematics. TripLake takes a year of raw sensor logs from 384 cars in Ann Arbor, Michigan (22.4 million readings from the [Vehicle Energy Dataset](https://github.com/gsoh/VED)) and turns them into answers a fleet operator can use: how much winter costs each kind of car, who drives hardest, and where in the city cars brake hard.

![A replayed trip on a map, and where the fleet brakes hard](docs/figures/documents_on_a_map.png)

## Highlights

- **Spark lakehouse.** The raw CSVs become bronze, silver and gold Parquet tables. The data shrinks 11× (3.0 GB to 264 MB), and one-week queries run more than 130× faster.
- **PostgreSQL star schema** for fleet-wide questions. Example finding: below −10 °C, gas cars use 15% more fuel and hybrids 31% more, and below freezing plug-in hybrids use three times as much.
- **JSONB trip documents with PostGIS routes** in the same database. One lookup replays a whole trip, and a spatial index finds every trip that passed a given place.
- **Checked end to end.** 14 reconciliation checks trace every reading, trip and kilometre from the raw files to the warehouse, and 147 tests cover each step.

**Stack:** Python · Apache Spark (PySpark) · Parquet · PostgreSQL 17 · PostGIS · pandas · pytest · Docker

**Read more:** [the report](report/report.pdf) (7 pages) · [the slides](docs/TripLake_showcase.pdf) · [quick start](#quick-start)

## The problem

A fleet operator running gas, hybrid and electric cars wants to know **what drives energy use and risky driving, and how much winter costs each kind of car.** Telematics data makes this hard because it grows fast: each car writes a row up to ten times a second. These 384 cars wrote 3 GB in just over a year; 10,000 cars at the same rate would write about 76 GB a year.

| Part | Format | Contents |
|---|---|---|
| Sensor log | 54 weekly CSVs, 3.0 GB | 22,436,808 readings over 32,552 trips: time, GPS, speed and up to 17 engine and battery signals |
| Vehicles | 2 spreadsheets, 384 rows | powertrain (264 gas, 93 hybrid, 24 plug-in hybrid, 3 electric), engine, weight, transmission |

Two properties of the log shaped the design:
- **Sparse by powertrain.** Gas cars report air flow but no battery; EVs report battery voltage and current but no air flow. Most columns are empty for most cars.
- **Sample-and-hold.** A row is written whenever *any* sensor reports, and every other column repeats its last value. Only 37% of rows carry a new speed.

### Questions
Across the whole fleet (star schema):

| | Question |
|---|---|
| Q1 | How much more fuel or energy does each powertrain use in cold or hot weather? |
| Q2 | How much of each engine car's driving time is spent idling, by month? |
| Q3 | Does weekday rush hour change speed, idling and fuel use? |
| Q4 | Which vehicles are driven hardest (harsh brakes and accelerations per 100 km)? |
| Q5 | How does the fleet's monthly distance change over the year? |
| Q6 | How does fuel use change with engine size? |

About single trips and places (documents and routes):

| | Question |
|---|---|
| Q7 | What does one trip look like: its summary, harsh events and route, in one query? |
| Q8 | Which trips passed within a given distance of a place? |
| Q9 | Where in the city do many different cars brake hard? |

## Architecture

```mermaid
flowchart LR
    subgraph lake["Spark + Parquet lake (schema-on-read)"]
        raw["Raw VED<br/>54 weekly CSVs, 3.0 GB"] --> bronze["Bronze<br/>Parquet by week, 264 MB"]
        bronze --> silver["Silver<br/>typed, per-trip steps,<br/>quality flags"]
        silver --> gold["Gold<br/>trips, events,<br/>routes, weather"]
    end
    subgraph pg["PostgreSQL 17 + PostGIS (schema-on-write)"]
        staging["staging<br/>lake tables as they are"]
        dw["dw<br/>star schema: Q1–Q6"]
        app["app<br/>JSONB trips + PostGIS routes: Q7–Q9"]
        staging --> dw
        staging --> app
    end
    gold -- COPY --> staging
    dw --> nb["Notebooks<br/>charts, maps,<br/>reconciliation"]
    app --> nb
```

- **Bronze** keeps the raw values unchanged, typed and partitioned by week, plus lineage columns.
- **Silver** types the columns, computes per-trip steps such as acceleration with window functions, and applies data-quality rules. A failing reading is kept with the bad value set to NULL and the rule recorded; the original goes to a quarantine table.
- **Gold** has one row per trip, one per harsh event, a route per trip and a daily fleet temperature.
- **PostgreSQL** copies gold into `staging` as it is, then loads the star schema (`dw`) and, in the same build, the trip documents (`app`).

The star schema is a small fact constellation: `fact_trip` (32,552 trips) and `fact_harsh_event` (55,060 events) share the vehicle, date and hour dimensions, and trips also join a temperature-band dimension. Details: [the report](report/report.pdf), section 2, and [docs/data_dictionary.md](docs/data_dictionary.md).

## Why each store fits

The data comes in three shapes, and four trade-offs decided where each one went: structure vs flexibility, joins vs embedding, single machine vs distributed, and consistency vs availability.

### Spark and Parquet for the sensor log
The raw log is large, sparse and append-only, so it goes on the flexible, distributed side. Bronze keeps every signal raw and nullable, and structure is applied only when silver reads it (schema-on-read): when two quality rules turned out wrong after the first build, each fix rebuilt only silver and gold, with no re-ingest.

In pandas the log would need about **5.7 GB** of memory (253 bytes per row, measured) on a laptop with 8 GB. Spark works one partition at a time and spills to disk when it must, and its main computation is a window over each trip (`PARTITION BY veh_id, trip_id`), so trips run in parallel and the same code would run on a cluster as the fleet grows.

Parquet, columnar and partitioned by week, made the lake **11× smaller** (3.0 GB → 264 MB). Across five runs, full scans ran **12–41× faster**, because Spark reads only the columns a query needs, and one-week queries **133–205× faster**, because Spark skips 53 of the 54 week folders without opening them.

![The same Spark SQL on CSV and on Parquet](docs/figures/csv_vs_parquet.png)

### A PostgreSQL star schema for the trip facts
After Spark the data has the opposite shape: 32,552 trips with the same measures, and questions known in advance. Columns are typed and every rule is enforced on write (`NOT NULL`, `CHECK`, `FOREIGN KEY`), so a bad load fails instead of storing bad rows; the first loads were rejected by three real data problems. The dimensions are small (24 to 395 rows), so joins are cheap, and ratios such as L/100 km are computed as `SUM(fuel) / SUM(distance)` per group, never stored. Each load runs as one ACID transaction, and upserts (`INSERT … ON CONFLICT DO UPDATE`) keep every surrogate key stable across re-runs.

Measured, not assumed: `COPY` loads the trips in **0.12 s** against 4.74 s for row-by-row inserts; the vehicle index makes one vehicle's lookup **57× faster**, while for Q3, which reads 58% of the table, the planner rightly scans instead; and after a bulk load, stale statistics made the planner read 26,494 pages instead of 700, so every build ends with `ANALYZE`.

### JSONB documents and PostGIS for single trips
An app that shows one trip on a map needs the opposite of the warehouse: everything about that trip in one read. So each trip is also stored as one JSONB document, with its vehicle and harsh events embedded and its route as a PostGIS line, and Q7 is a single primary-key lookup that returns JSON ready to draw. The gain is the shape of the answer, not speed (the star schema is slightly faster at this size, 0.22 vs 0.39 ms), and the cost is space: 76 MB against 8 MB for `fact_trip`, because every document repeats its vehicle and carries up to 150 route points. Each document holds only the signals its powertrain records, where the star schema keeps columns that are NULL for other powertrains.

Routes are `geography` lines, measured in metres on the earth's surface. A GiST index lets Q8 skip every route whose bounding box is far from the point: **hundreds of times faster** at a spot no car passed, but only 1.2× at Michigan Stadium, which 8% of all routes pass.

### Considered and not used
- **SQLite** lacks what the queries need: `FILTER` on window aggregates, `PERCENTILE_CONT`, exclusion constraints, materialized views, `COPY` and PostGIS.
- **MongoDB** would suit the trip documents too, but JSONB gives the same document model in the database that already holds the warehouse: one build loads both in transactions, and no second system has to be kept in step.
- **A cloud copy of the lake** (S3 + Athena) would add cost and setup without answering a new question while the data fits on one machine.

## Results

### The winter penalty (Q1)
Each powertrain's median consumption per 100 km in each temperature band is compared with its own at 10–20 °C, using a window aggregate that copies the baseline to every row:

```sql
MAX(median_fuel_l_per_100km) FILTER (WHERE temp_band_key = 4)   -- the 10 to 20 °C band
    OVER (PARTITION BY powertrain)                               -- copied to every row
```

Below −10 °C, gas cars use **15% more fuel** and hybrids **31% more**; plug-in hybrids use **three times the fuel** below 0 °C, because they run the engine for heat instead of driving on the battery; and EVs use 80% more energy at −10 to 0 °C (3 cars). Heat costs a little too: 5% more fuel for gas cars and 12% for hybrids above 30 °C.

![The winter penalty by powertrain](docs/figures/winter_penalty.png)

### How the fleet is driven (Q2–Q6)
- **Idling (Q2):** in the median month, gas cars idle for 21.5% of their driving time, hybrids 1.4% and plug-in hybrids 0.6%: hybrids switch the engine off when they stop.
- **Rush hour (Q3)** barely matters in Ann Arbor: gas cars average 34.9 km/h in weekday rush hour and 34.5 off-peak, with similar fuel use.
- **Harsh driving (Q4):** across the 282 cars with at least 100 km, harsh events per 100 km range from 0.7 to 147, but the powertrain medians only from 24 to 40. Cars differ far more than powertrains.
- **Monthly distance (Q5):** fleet distance fell from 18,339 km in November 2017 to about 11,000 km a month in late 2018 as fewer cars reported (332 active, then about 210).
- **Engine size (Q6):** median fuel use rises steadily with engine size, from 7.5 L/100 km (1.6 L or less) to 13.1 (over 3.5 L).

### Single trips and places (Q7–Q9)
Q7 returns a whole trip, with its harsh events and its route as GeoJSON, as one JSON object (map above, left). Q8 found **2,611 trips** within 300 m of Michigan Stadium. Q9 snaps every harsh brake to a grid and keeps cells where at least five different cars braked hard, so one driver's commute is not a hotspot: the busiest cell, about 220 × 165 m, had **236 harsh brakes from 63 cars** (map above, right).

Per-100 km figures count only trips of at least 0.5 km. Every query is in [`sql/queries/`](sql/queries/), and the notebooks show each result next to its data.

## Correctness

Every layer must account for every row of the layer before it. [Notebook 03](notebooks/03_results_reconciliation.ipynb) recomputes each number from the files and the database, without using the pipeline's own summaries, and 147 automated tests check each step; most queries are compared with an answer computed separately in pandas from the Parquet files.

| Check | Expected | Actual | Result |
|---|---|---|---|
| Readings: raw CSV → bronze (and each of the 54 weeks) | 22,436,808 | 22,436,808 | PASS |
| Readings: bronze → silver | 22,436,808 | 22,436,808 | PASS |
| Trips: silver → gold → `fact_trip` → trip documents | 32,552 | 32,552 | PASS |
| Harsh events: gold → `fact_harsh_event` → event points → inside documents | 55,060 | 55,060 | PASS |
| Distance (km): gold → `fact_trip` | 167,954.4 | 167,954.4 | PASS |
| Distance to the metre: `fact_trip` → documents | 167,954.556 | 167,954.556 | PASS |
| Fuel (L) and battery energy (kWh): gold → `fact_trip` | 10,432.5 · 2,495.6 | 10,432.5 · 2,495.6 | PASS |
| Trips whose vehicle is missing | 0 | 0 | PASS |

The checks and the profiling behind them caught four real problems:
- **Fake acceleration.** Acceleration computed row by row reached 39 m/s² at the 99.9th percentile, which no car can do, because rows repeat the last speed. Measuring only between real speed updates 1–3 s apart cut harsh accelerations from **98,741 to 26,533**.
- **Rules that would have rejected valid data.** A 0–100% engine-load rule would have rejected 23,611 readings from turbocharged engines, and a "0% battery with voltage present" rule 856,070 readings from plug-in hybrids with an empty battery.
- **Negative time offsets.** 4 trips (2,702 readings) start their clock after the first reading; the rule was dropped and the finding documented.
- **Floating-point noise.** A battery at 100.000031% and 914.0000000000003 s of idling in a 914 s trip broke exact rules, so battery charge is stored as `NUMERIC(5,2)`.

![Sample-and-hold: rows repeat the last speed until the next update](docs/figures/sample_and_hold.png)

All known data problems and how each is handled: [docs/data_quality.md](docs/data_quality.md).

## Limitations and next steps
- Temperature comes from the cars' own outside-air sensors (median per day), which read warm after idling and over-represent daytime driving; a weather station would be better.
- The EV results rest on 3 cars.
- The documents copy warehouse data and stay in step only because each build reloads both.
- Spark ran in local mode, so the evidence for it is memory headroom and parallelism, not measured cluster speed-ups.

**Next steps:**
- **Schedule it with Airflow.** Load only new weeks instead of rebuilding the year, run each stage (ingest, vehicle tables, transform, features, warehouse) as an Airflow task in order, and stop the run when a reconciliation check fails. Run the test suite on every commit.
- **Move to AWS when the data outgrows one machine.** Keep the lake in Amazon S3, catalog it in AWS Glue and query it with Athena. Athena charges by the data it scans, so the week partitioning that let Spark read 1 of 54 folders would cut its cost the same way. Run the Spark jobs on Amazon EMR, write Apache Iceberg tables so readers never see a half-written layer, and host PostgreSQL on Amazon RDS.

## Quick start
Requirements: Python 3.11, Java 17+ (for Spark) and Docker.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && pip install -e .

docker compose up -d                                   # Postgres 17 + PostGIS on localhost:5432
psql postgresql://triplake:triplake@localhost:5432/triplake -f sql/setup/00_init.sql

python -m triplake.ingest                              # sensor CSVs → bronze signals
python -m triplake.static                              # vehicle spreadsheets → bronze + silver vehicles
python -m triplake.transform                           # bronze signals → silver signals (~3 min)
python -m triplake.features                            # silver → gold (~2 min)
python -m triplake.warehouse --reset                   # gold → star schema + trip documents (~11 s)
python -m triplake.notebooks                           # run every notebook and save outputs (~90 s)

python -m triplake.benchmark                           # CSV vs Parquet timings (--explain QUERY prints the plan)
pytest                                                 # all tests; `pytest -m warehouse` runs one stage
ruff format . && ruff check .                          # formatting + lint
```

The built lake (bronze, silver, gold) is committed, so to explore the results you can skip the Spark steps: start Postgres, run the setup SQL and `python -m triplake.warehouse --reset`. Notebook 01 and the benchmark also read the raw CSVs, which aren't committed: they unpack them from `Data/` the first time (about 30 s). Every stage is idempotent, so it is always safe to re-run. Set `TRIPLAKE_MAX_WEEKS=4` for a quick run on the first 4 weeks.

## Repository layout
| Path | What's there |
|---|---|
| `src/triplake/` | The pipeline package |
| `sql/setup/` | Database bootstrap: PostGIS and the `staging`, `dw` and `app` schemas |
| `sql/spark/` | Spark SQL run against the lake: reconciliation, the per-trip window step, harsh events, the trip aggregation |
| `sql/ddl/`, `sql/load/` | PostgreSQL tables (staging, dimensions, facts, the materialized view, the documents) and the loads that fill them |
| `sql/queries/` | Q1–Q9, one file each |
| `notebooks/` | The walkthrough, saved with outputs: `00_setup`, `01_spark_lakehouse`, `02_postgres_warehouse`, `03_results_reconciliation`, `04_documents_geo` |
| `tests/` | pytest suite, one file per component, grouped by stage (`-m bronze`, `-m silver`, …) |
| `docs/` | Data dictionary, data-quality log, the dataset's original README, the showcase slides |
| `docs/figures/` | Charts and maps (PNG), written by the notebooks |
| `docker/`, `docker-compose.yml` | The local PostgreSQL 17 + PostGIS container |
| `Data/` | The VED archives as published |
| `lake/` | The generated lake: bronze, silver, gold and the run summaries in `_meta/` (committed; the 3.0 GB of unpacked landing CSVs are not, the ingest step recreates them) |

| Module | Job |
|---|---|
| `config.py` | Every path, setting and domain constant in one place (overridable with environment variables, see `.env.example`) |
| `spark.py` | The SparkSession factory, tuned for a laptop |
| `ingest.py` | Sensor readings, raw → bronze: extract the archives, count raw rows, write Parquet partitioned by week |
| `static.py` | Vehicle spreadsheets → both vehicle layers: bronze (the two spreadsheets as delivered) and silver (one cleaned table with parsed engine and transmission fields and data-quality flags) |
| `reconcile.py` | Raw-vs-bronze row counts, per week |
| `transform.py`, `quality.py` | Sensor readings, bronze → silver: per-trip window step, data-quality rules, quarantine; joins the silver vehicle table for each car's powertrain |
| `features.py` | Silver → gold: trip features, harsh events, routes, daily weather |
| `warehouse.py` | Gold → PostgreSQL: COPY into staging, load the star schema and documents, run the queries |
| `benchmark.py` | CSV vs Parquet query timings |
| `charts.py` | Charts and maps in one consistent style |
| `notebooks.py` | Runs the notebooks headless (Restart & Run All) and saves their outputs |
| `db.py` | Small PostgreSQL helpers (psycopg 3) |

## Documentation
| Doc | Read it for |
|---|---|
| [report/report.pdf](report/report.pdf) | The full write-up: architecture, why each store, measurements, results, reflection |
| [docs/data_dictionary.md](docs/data_dictionary.md) | Every table and column: meaning, unit, which powertrains report it |
| [docs/data_quality.md](docs/data_quality.md) | Known data problems and how each is handled |
| [docs/VED_DATASET.md](docs/VED_DATASET.md) | The dataset's original README |

## Data and license
The Vehicle Energy Dataset is by G. S. Oh, D. J. LeBlanc and H. Peng: *Vehicle Energy Dataset (VED), a large-scale dataset for vehicle energy consumption research*, IEEE Transactions on Intelligent Transportation Systems, 2020 ([doi:10.1109/TITS.2020.3035596](https://doi.org/10.1109/TITS.2020.3035596)), published at [github.com/gsoh/VED](https://github.com/gsoh/VED) under the Apache License 2.0 ([Data/LICENSE](Data/LICENSE)). That license covers the dataset in `Data/` and the lake built from it in `lake/`.
