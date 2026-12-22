# Flights Over India

A batch data pipeline that tracks aircraft over Indian airspace using the
OpenSky Network API, detects individual flights and their routes with PySpark,
and loads them into a PostgreSQL star schema for analytics.

Runs entirely on a laptop (WSL Ubuntu + Docker). No cloud services.

## Architecture

```
OpenSky API ──(every 10 min)──> data/raw/opensky/date=YYYY-MM-DD/hour=HH/*.json.gz
                                        │
                             (daily, PySpark batch)
                                        ▼
                data/curated/{positions,flights}/date=YYYY-MM-DD/  (Parquet)
                                        │
                         (idempotent load, psycopg2)
                                        ▼
              PostgreSQL 16 (Docker) ── fact_flight, dim_airport, dim_airline
                                        │
                                        ▼
                         SQL analytics views (sql/02_analytics.sql)
```

| Stage | Tool | Scheduled by |
|---|---|---|
| Ingestion | Python, `requests`, OAuth2 client credentials | Windows Task Scheduler, every 10 min |
| Transform | PySpark 3.5 (local mode) | Windows Task Scheduler, daily 11:00 IST |
| Warehouse | PostgreSQL 16 in Docker | — |
| Analytics | SQL views | — |

## How it works

**1. Ingestion (`ingest/fetch_states.py`)**
Every 10 minutes, fetches all aircraft state vectors inside India's bounding box
(lat 6.5–35.7, lon 68.1–97.4) and saves the raw JSON, gzipped, into a
date/hour partitioned folder. Each call costs 4 API credits; 144 calls/day
= 576 of the 4,000 free daily credits.

**2. Transform (`spark/process_day.py`)**
- Flattens snapshots into one row per aircraft position, with data-quality filters.
- **Flight detection:** positions are ordered per aircraft (`icao24`) with a
  window function; a gap of more than 30 minutes without a signal starts a
  new flight.
- **Route detection:** the first and last position of a flight are matched to
  the nearest airport (haversine distance, within 30 km), but only when the
  aircraft is below 3,000 m or on the ground. The airport table is small, so it
  is broadcast to avoid a shuffle.
- Writes Parquet partitioned by date, with `overwrite` mode, so re-runs are safe.

**3. Load (`load/load_postgres.py`)**
Deletes the day's rows and inserts them again in a single transaction, so
loading the same day twice never creates duplicates. Every load is recorded in
`etl_load_log`.

**4. Orchestration (`run_daily.sh`)**
Checks that raw data exists, makes sure Postgres is up (`pg_isready`), then runs
the Spark job and the loader. `set -euo pipefail` stops the batch at the first
failure. Defaults to yesterday (UTC); pass a date to backfill.

## Data model

Star schema: `fact_flight` (one row per detected flight) joined to
`dim_airport` and `dim_airline`. `airline_icao` has no foreign key on purpose:
foreign and charter airlines appear that are not in the dimension, and one
unknown code should not fail a whole day's load.

## Analytics views

| View | Question |
|---|---|
| `v_busiest_routes` | Which routes have the most flights? |
| `v_airport_hourly_departures` | When (IST hour) does each airport get busy? |
| `v_weekday_vs_weekend` | Do routes get more flights on weekends? |
| `v_airline_share` | Market share by airline (window function) |
| `v_daily_coverage` | What % of flights got a route? (data-quality check) |

## Run it

```bash
cp .env.example .env            # add OpenSky client id/secret
uv venv --python 3.11 && source .venv/bin/activate
uv pip install -r requirements.txt
docker compose up -d            # Postgres on localhost:5433

python ingest/fetch_states.py --local     # one snapshot
./run_daily.sh 2026-12-21                 # transform + load one day
docker exec -i flights-db psql -U flights -d flights < sql/02_analytics.sql
```

## First results (2026-12-21)

21 snapshots, 6,577 positions, 1,692 flights detected, 20 with a full route
(1.2%). About 340 aircraft per snapshot over India.

## Limitations

- **Laptop-only:** data is collected only while the laptop is on, so there are
  gaps (e.g. overnight). Daily numbers are not full-day counts.
- **Low route coverage:** with 10-minute snapshots, an aircraft is rarely seen
  close to an airport at low altitude, so most flights get no origin or
  destination. Coverage is tracked in `v_daily_coverage`.
- **Flight times are approximate:** `first_seen`/`last_seen` are when the
  aircraft was first and last seen in a snapshot, not actual take-off and
  landing times.
- **OpenSky coverage** depends on volunteer ADS-B receivers and is thinner in
  some regions of India.

## Possible improvements

- Shorter polling interval or OpenSky's flights endpoint to improve route coverage
- Move raw storage to S3 and scheduling to Airflow or cron on an always-on machine
- Data-quality tests (e.g. Great Expectations) and a dashboard on top of the views