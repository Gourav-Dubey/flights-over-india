#!/usr/bin/env bash
# Run by Windows Task Scheduler every 10 minutes
cd "$HOME/flights-over-india"
set -a; source .env; set +a
mkdir -p logs
echo "$(date -u '+%Y-%m-%d %H:%M:%S') RUN START" >> logs/ingest.log
.venv/bin/python ingest/fetch_states.py --local >> logs/ingest.log 2>&1