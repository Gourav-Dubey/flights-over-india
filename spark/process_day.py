"""
Daily PySpark job: raw OpenSky snapshots (one UTC day) -> clean Parquet.
Outputs:
<out>/positions/date=YYYY-MM-DD/   one row per aircraft position (deduplicated)
<out>/flights/date=YYYY-MM-DD/     one row per detected flight with origin/destination
Usage:
  python spark/process_day.py --date 2026-12-20
"""
import argparse
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
RAW_SCHEMA = "time LONG, states ARRAY<ARRAY<STRING>>"
# Index of each field inside one OpenSky "state vector" array
FIELDS = {
    "icao24": 0, "callsign": 1, "origin_country": 2, "time_position": 3,
    "last_contact": 4, "longitude": 5, "latitude": 6, "baro_altitude": 7,
    "on_ground": 8, "velocity": 9, "true_track": 10, "vertical_rate": 11,
    "geo_altitude": 13, "squawk": 14,
}
NEW_FLIGHT_GAP_SEC = 30 * 60      # no signal for 30 min => a new flight starts
LOW_ALTITUDE_M = 3000             # below this we trust the "nearest airport"
AIRPORT_RADIUS_KM = 30
def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance between two points, as a Spark column."""
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (F.sin(dlat / 2) ** 2 +
         F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return 2 * 6371 * F.asin(F.sqrt(a))
def read_positions(spark, raw_dir, day):
    raw = (spark.read.text(f"{raw_dir}/date={day}/hour=*/*.json.gz")
           .select(F.from_json("value", RAW_SCHEMA).alias("j"))
           .select(F.col("j.time").alias("snapshot_ts"),
                   F.explode("j.states").alias("s")))
    cols = [F.col("snapshot_ts")]
    for name, idx in FIELDS.items():
        cols.append(F.col("s")[idx].alias(name))
    df = raw.select(*cols)
    df = (df
          .withColumn("callsign", F.nullif(F.trim("callsign"), F.lit("")))
          .withColumn("ts", F.coalesce(F.col("time_position").cast("long"),
                                       F.col("last_contact").cast("long")))
          .withColumn("latitude", F.col("latitude").cast("double"))
          .withColumn("longitude", F.col("longitude").cast("double"))
          .withColumn("baro_altitude", F.col("baro_altitude").cast("double"))
          .withColumn("geo_altitude", F.col("geo_altitude").cast("double"))
          .withColumn("velocity", F.col("velocity").cast("double"))
          .withColumn("true_track", F.col("true_track").cast("double"))
          .withColumn("vertical_rate", F.col("vertical_rate").cast("double"))
          .withColumn("on_ground", F.col("on_ground").cast("boolean"))
          .withColumn("altitude_m", F.coalesce("baro_altitude", "geo_altitude"))
          .filter(F.col("latitude").isNotNull() & F.col("longitude").isNotNull()
& F.col("ts").isNotNull())

          # same aircraft + same position timestamp = duplicate record
          .dropDuplicates(["icao24", "ts"])
          .withColumn("event_time", F.timestamp_seconds("ts")))
    return df 

def build_flights(pos, airports):
    w = Window.partitionBy("icao24").orderBy("ts")
    pos = (pos
           .withColumn("prev_ts", F.lag("ts").over(w))
           .withColumn("new_flight",
                       (F.col("prev_ts").isNull() |
                        ((F.col("ts") - F.col("prev_ts")) > NEW_FLIGHT_GAP_SEC))
                       .cast("int"))
           .withColumn("flight_seq", F.sum("new_flight").over(w)))
    point = F.struct("ts", "latitude", "longitude", "altitude_m", "on_ground")
    flights = (pos.groupBy("icao24", "flight_seq")
               .agg(F.max("callsign").alias("callsign"),
                    F.first("origin_country", ignorenulls=True).alias("origin_country"),
                    F.min_by(point, "ts").alias("first_pt"),
                    F.max_by(point, "ts").alias("last_pt"),
                    F.count("*").alias("n_positions"),
                    F.max("altitude_m").alias("max_altitude_m")))
    flights = flights.withColumn(
        "flight_id", F.concat_ws("_", "icao24",
                                 F.date_format(F.timestamp_seconds("first_pt.ts"),
                                               "yyyyMMddHHmm")))
    ap = F.broadcast(airports)
    def nearest(point_col, prefix):
        # Only label an airport if the aircraft was low / on the ground there
        cand = (flights.select("flight_id", point_col)
                .filter((F.col(f"{point_col}.altitude_m") < LOW_ALTITUDE_M) |
                        F.col(f"{point_col}.on_ground"))
                .crossJoin(ap)
                .withColumn("dist_km", haversine_km(
                    F.col(f"{point_col}.latitude"), F.col(f"{point_col}.longitude"),
                    F.col("ap_lat"), F.col("ap_lon")))
                .filter(F.col("dist_km") <= AIRPORT_RADIUS_KM))
        rank = Window.partitionBy("flight_id").orderBy("dist_km")
        return (cand.withColumn("r", F.row_number().over(rank))
                .filter("r = 1")
                .select("flight_id",
                        F.col("iata").alias(f"{prefix}_airport"),
                        F.round("dist_km", 1).alias(f"{prefix}_dist_km")))
    flights = (flights
               .join(nearest("first_pt", "origin"), "flight_id", "left")
               .join(nearest("last_pt", "dest"), "flight_id", "left"))
    return flights.select(
        "flight_id", "icao24", "callsign",
        F.substring("callsign", 1, 3).alias("airline_icao"),
        "origin_country",
        F.timestamp_seconds("first_pt.ts").alias("first_seen"),
        F.timestamp_seconds("last_pt.ts").alias("last_seen"),
        ((F.col("last_pt.ts") - F.col("first_pt.ts")) / 60).cast("int")
        .alias("duration_min"),
        "origin_airport", "dest_airport",
        F.when(F.col("origin_airport").isNotNull() & F.col("dest_airport").isNotNull()
& (F.col("origin_airport") != F.col("dest_airport")),
               F.concat_ws("-", "origin_airport", "dest_airport")).alias("route"),
        "n_positions", "max_altitude_m")    

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True, help="UTC date, e.g. 2026-12-20")
    p.add_argument("--raw-dir", default="data/raw/opensky")
    p.add_argument("--out-dir", default="data/curated")
    p.add_argument("--airports", default="config/airports_in.csv")

    a = p.parse_args()
    spark = (SparkSession.builder.appName(f"flights-{a.date}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")   # small data, laptop
             .getOrCreate())
    airports = (spark.read.option("header", True).csv(a.airports)
                .select("iata", F.col("latitude").cast("double").alias("ap_lat"),
                        F.col("longitude").cast("double").alias("ap_lon")))
    pos = read_positions(spark, a.raw_dir, a.date).cache()
    flights = build_flights(pos, airports).cache()
    # ---- basic data quality checks ---
    n_pos, n_fl = pos.count(), flights.count()
    n_route = flights.filter(F.col("route").isNotNull()).count()
    print(f"[DQ] positions={n_pos} flights={n_fl} flights_with_route={n_route}")
    assert n_pos > 0, "No positions found for this date"
    bad = pos.filter(~F.col("latitude").between(-90, 90) |
                     ~F.col("longitude").between(-180, 180)).count()
    assert bad == 0, f"{bad} rows with invalid coordinates"
    (pos.drop("prev_ts", "new_flight", "flight_seq")
        .write.mode("overwrite").parquet(f"{a.out_dir}/positions/date={a.date}"))
    flights.write.mode("overwrite").parquet(f"{a.out_dir}/flights/date={a.date}")
    print(f"[OK] wrote Parquet for {a.date} to {a.out_dir}")
    spark.stop()
if __name__ == "__main__":
    main()