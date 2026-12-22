"""
Load one day of curated flights Parquet into PostgreSQL (idempotent).
Usage:
  python load/load_postgres.py --date 2026-12-21
Re-running for the same date replaces that day's rows (no duplicates).
"""
import argparse
import os

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

DSN = os.getenv("WAREHOUSE_DSN",
                "postgresql://flights:flights@localhost:5433/flights")

COLS = ["flight_id", "flight_date", "icao24", "callsign", "airline_icao",
        "origin_country", "first_seen", "last_seen", "duration_min",
        "origin_airport", "dest_airport", "route", "n_positions",
        "max_altitude_m"]


def load_airports(cur, path="config/airports_in.csv"):
    ap = pd.read_csv(path)
    rows = list(ap[["iata", "name", "city", "latitude", "longitude"]]
                .itertuples(index=False, name=None))
    execute_values(cur, """
        INSERT INTO dim_airport (iata, name, city, latitude, longitude)
        VALUES %s ON CONFLICT (iata) DO NOTHING""", rows)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    p.add_argument("--curated", default="data/curated")
    a = p.parse_args()

    df = pd.read_parquet(f"{a.curated}/flights/date={a.date}")
    df["flight_date"] = a.date
    for c in ("first_seen", "last_seen"):          # Spark writes UTC instants
        df[c] = pd.to_datetime(df[c], utc=True)    # make them timezone-aware
    df = df[COLS].astype(object).where(df[COLS].notna(), None)  # NaN -> NULL
    rows = list(df.itertuples(index=False, name=None))

    with psycopg2.connect(DSN) as conn, conn.cursor() as cur:
        with open("sql/01_schema.sql") as f:
            cur.execute(f.read())
        load_airports(cur)
        # idempotent: delete the day, then insert it again (one transaction)
        cur.execute("DELETE FROM fact_flight WHERE flight_date = %s", (a.date,))
        execute_values(cur, f"INSERT INTO fact_flight ({', '.join(COLS)}) VALUES %s",
                       rows)
        cur.execute("INSERT INTO etl_load_log (flight_date, rows_loaded) "
                    "VALUES (%s, %s)", (a.date, len(rows)))
    print(f"[OK] loaded {len(rows)} flights for {a.date}")


if __name__ == "__main__":
    main()