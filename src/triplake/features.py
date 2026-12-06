"""Silver → gold: one row per trip, per harsh event, per route and per day.

1. add_harsh_events()   sql/spark/harsh_events.sql: marks harsh readings, numbers the events
2. aggregate_trips()    sql/spark/trip_features.sql: one row per trip (distance, fuel, ...)
3. add_trip_context()   the day's temperature and per-100 km ratios
4. trip_events()        sql/spark/trip_events.sql: one row per harsh event
5. trip_routes()        each trip's GPS track, downsampled to a WKT LineString (for PostGIS)
6. daily_weather()      the fleet's outside-temperature sensors → one temperature per day
7. run()                writes all four gold tables plus a summary

python -m triplake.features
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import config, transform
from .spark import get_spark, run_sql_file

SILVER_VIEW = "silver_signals"
READINGS_VIEW = "trip_readings"
GOLD_SUMMARY_FILE = config.META / "gold_summary.json"


@dataclass(frozen=True)
class GoldSummary:
    silver_trips: int
    trips: int
    events_by_type: dict[str, int]
    harsh_events_counted_in_trips: int
    routes: int
    weather_days: int
    distance_km: float
    fuel_l: float
    energy_kwh: float


# ---- Step 1: harsh-event markers ---------------------------------------------------


def add_harsh_events(spark: SparkSession, silver: DataFrame) -> DataFrame:
    """Silver readings + harsh_type and harsh_event_no (gaps and islands, in SQL)."""
    silver.createOrReplaceTempView(SILVER_VIEW)
    args = {
        "harsh_brake_ms2": config.HARSH_BRAKE_MS2,
        "harsh_accel_ms2": config.HARSH_ACCEL_MS2,
        "max_plausible_accel_ms2": config.MAX_PLAUSIBLE_ACCEL_MS2,
    }
    return run_sql_file(spark, "harsh_events.sql", args=args)


# ---- Steps 2-3: one row per trip, with its context ---------------------------------


def aggregate_trips(spark: SparkSession, readings: DataFrame) -> DataFrame:
    """Run sql/spark/trip_features.sql over `readings`: one row per trip."""
    readings.createOrReplaceTempView(READINGS_VIEW)
    args = {
        "air_fuel_ratio": config.STOICHIOMETRIC_AIR_FUEL_RATIO,
        "fuel_density_g_per_l": config.GASOLINE_DENSITY_G_PER_L,
    }
    return run_sql_file(spark, "trip_features.sql", args=args)


def add_trip_context(trips: DataFrame, weather: DataFrame) -> DataFrame:
    """The trip day's fleet temperature, plus ratios that compare trips of any length.

    Per-100 km ratios are NULL for trips under MIN_DISTANCE_FOR_RATIOS_KM: 10 m of driving
    with one harsh brake is not "10,000 harsh brakes per 100 km".
    """
    day_temperature = weather.select(F.col("date").alias("start_date"), "temp_c")
    with_temperature = trips.withColumn("start_date", F.to_date("start_ts")).join(
        day_temperature, "start_date", "left"
    )
    return with_temperature.withColumns(_ratio_columns()).drop("start_date")


def _ratio_columns() -> dict:
    long_enough = F.col("distance_km") >= config.MIN_DISTANCE_FOR_RATIOS_KM

    def per_100km(column: str):
        return F.when(long_enough, F.col(column) / F.col("distance_km") * 100)

    harsh_events = F.col("harsh_brakes") + F.col("harsh_accels")
    return {
        "fuel_l_per_100km": per_100km("fuel_l"),
        "kwh_per_100km": per_100km("energy_kwh"),
        "harsh_per_100km": F.when(long_enough, harsh_events / F.col("distance_km") * 100),
        "idle_pct": F.when(F.col("duration_s") > 0, F.col("idle_s") / F.col("duration_s") * 100),
        "fuel_cost_usd": F.col("fuel_l") * config.GAS_PRICE_USD_PER_L,
    }


# ---- Step 4: one row per harsh event --------------------------------------------------


def trip_events(spark: SparkSession, readings: DataFrame) -> DataFrame:
    readings.createOrReplaceTempView(READINGS_VIEW)
    return run_sql_file(spark, "trip_events.sql")


# ---- Step 5: routes -------------------------------------------------------------------


def trip_routes(silver: DataFrame, max_points: int = config.ROUTE_MAX_POINTS) -> DataFrame:
    """Each trip's track as a WKT LineString of at most `max_points` positions.

    GPS is sample-and-hold, like speed, so repeated positions are dropped first (689 readings
    per trip → 130 positions on average, up to 1,965); then every k-th position is kept, plus
    the last one (86 on average). The cap bounds the size of a replayed trip, and at map
    zoom 150 points look the same as 1,965.
    """
    trip = Window.partitionBy("veh_id", "trip_id")
    in_order = trip.orderBy("offset_ms")
    positions = _distinct_positions(silver, in_order)
    numbered = positions.withColumns(
        {"point_no": F.row_number().over(in_order), "points": F.count("*").over(trip)}
    )
    step = F.ceil(F.col("points") / (max_points - 1))
    kept = numbered.where(
        ((F.col("point_no") - 1) % step == 0) | (F.col("point_no") == F.col("points"))
    )
    route = kept.groupBy("veh_id", "trip_id").agg(
        F.array_sort(F.collect_list(F.struct("point_no", "lon", "lat"))).alias("track")
    )
    return route.select(
        "veh_id",
        "trip_id",
        F.size("track").alias("n_points"),
        _linestring_wkt("track").alias("route_wkt"),
    ).where(F.col("n_points") >= 2)


def _distinct_positions(silver: DataFrame, in_order: Window) -> DataFrame:
    located = silver.where(F.col("lat").isNotNull() & F.col("lon").isNotNull())
    previous_lat = F.lag("lat").over(in_order)
    previous_lon = F.lag("lon").over(in_order)
    moved = previous_lat.isNull() | (F.col("lat") != previous_lat) | (F.col("lon") != previous_lon)
    # A window can't sit in a WHERE: compute it as a column first, then filter on it.
    positions = located.select("veh_id", "trip_id", "offset_ms", "lat", "lon")
    return positions.withColumn("moved", moved).where("moved").drop("moved")


def _linestring_wkt(track: str):
    """WKT is "lon lat" (x y) order: LINESTRING(-83.74 42.28, -83.73 42.29, ...)."""
    pairs = F.transform(track, lambda p: F.concat_ws(" ", p["lon"], p["lat"]))
    return F.concat(F.lit("LINESTRING("), F.array_join(pairs, ", "), F.lit(")"))


# ---- Step 6: weather from the fleet ---------------------------------------------------


def daily_weather(silver: DataFrame) -> DataFrame:
    """One outside temperature per day: the median of every OAT reading the fleet logged.

    VED has no weather data, but ~40 cars a day carry an outside-air sensor. The median
    ignores a few faulty sensors; -40 and 60 °C are the sensor's "no value" extremes.
    """
    low, high = config.OAT_SENSOR_LIMITS_C
    valid = silver.where((F.col("oat_c") > low) & (F.col("oat_c") < high))
    by_day = valid.groupBy(F.to_date("event_ts").alias("date"))
    return by_day.agg(
        F.percentile_approx("oat_c", 0.5).alias("temp_c"),
        F.count_distinct("veh_id").alias("vehicles"),
        F.count("*").alias("readings"),
    )


# ---- Step 7: write ---------------------------------------------------------------------


def run(spark: SparkSession) -> GoldSummary:
    silver = transform.read_silver(spark)
    # Trips and events both scan the marked readings: persist so the windows run once.
    readings = add_harsh_events(spark, silver).persist(StorageLevel.DISK_ONLY)
    _write(daily_weather(silver), config.GOLD_DAILY_WEATHER)
    trips = add_trip_context(aggregate_trips(spark, readings), read_gold(spark, "weather"))
    _write(trips, config.GOLD_TRIP_FEATURES)
    _write(trip_events(spark, readings), config.GOLD_TRIP_EVENTS)
    readings.unpersist()
    _write(trip_routes(silver), config.GOLD_TRIP_ROUTES, files=4)
    summary = _summarize(spark, silver)
    GOLD_SUMMARY_FILE.write_text(json.dumps(asdict(summary), indent=1))
    return summary


def _write(table: DataFrame, path, files: int = 1) -> None:
    # Gold tables are small (one row per trip/event/day): a few files, not one per task.
    table.coalesce(files).write.mode("overwrite").parquet(str(path))


GOLD_TABLES = {
    "trips": config.GOLD_TRIP_FEATURES,
    "events": config.GOLD_TRIP_EVENTS,
    "routes": config.GOLD_TRIP_ROUTES,
    "weather": config.GOLD_DAILY_WEATHER,
}


def read_gold(spark: SparkSession, table: str) -> DataFrame:
    return spark.read.parquet(str(GOLD_TABLES[table]))


def _summarize(spark: SparkSession, silver: DataFrame) -> GoldSummary:
    trips = read_gold(spark, "trips")
    events = read_gold(spark, "events")
    totals = trips.agg(
        F.count("*").alias("trips"),
        F.sum(F.col("harsh_brakes") + F.col("harsh_accels")).alias("harsh"),
        F.sum("distance_km").alias("distance_km"),
        F.sum("fuel_l").alias("fuel_l"),
        F.sum("energy_kwh").alias("energy_kwh"),
    ).first()
    events_by_type = {
        row.event_type: row["count"] for row in events.groupBy("event_type").count().collect()
    }
    return GoldSummary(
        silver_trips=silver.select("veh_id", "trip_id").distinct().count(),
        trips=totals.trips,
        events_by_type=dict(sorted(events_by_type.items())),
        harsh_events_counted_in_trips=totals.harsh,
        routes=read_gold(spark, "routes").count(),
        weather_days=read_gold(spark, "weather").count(),
        distance_km=round(totals.distance_km, 1),
        fuel_l=round(totals.fuel_l, 1),
        energy_kwh=round(totals.energy_kwh, 1),
    )


if __name__ == "__main__":
    print(run(get_spark()))
