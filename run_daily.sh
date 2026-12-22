#!/usr/bin/env bash
# Daily batch: local raw snapshots -> PySpark -> Parquet -> PostgreSQL
# Usage: ./run_daily.sh 2026-12-21      (default: yesterday, UTC)
set -euo pipefail
cd "$HOME/flights-over-india"
set -a; source .env; set +a

DAY="${1:-$(date -u -d 'yesterday' +%Y-%m-%d)}"
PY=.venv/bin/python
RAW="data/raw/opensky/date=$DAY"

echo "== 1/4 check raw snapshots for $DAY"
if [ ! -d "$RAW" ]; then
  echo "No raw data for $DAY ($RAW missing). Stopping."
  exit 1
fi
echo "found $(ls "$RAW"/*/*.json.gz | wc -l) snapshots"

echo "== 2/4 make sure Postgres is running"
docker compose up -d
until docker exec flights-db pg_isready -U flights -q; do sleep 1; done

echo "== 3/4 PySpark transform"
$PY spark/process_day.py --date "$DAY"

echo "== 4/4 load PostgreSQL"
$PY load/load_postgres.py --date "$DAY"

echo "DONE $DAY"