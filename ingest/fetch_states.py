"""
Fetch live aircraft positions over India from OpenSky and land the raw
response (gzip JSON) in S3 (or a local folder when testing).
Usage:
    python ingest/fetch_states.py            # upload to S3
    python ingest/fetch_states.py --local    # save under data/raw/ only
"""
import argparse
import gzip
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
import requests
TOKEN_URL = ("https://auth.opensky-network.org/auth/realms/opensky-network"
             "/protocol/openid-connect/token")
STATES_URL = "https://opensky-network.org/api/states/all"
# Bounding box around Indian airspace (lat/lon in decimal degrees)
INDIA_BBOX = {"lamin": 6.5, "lamax": 35.7, "lomin": 68.1, "lomax": 97.4}
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("fetch_states")
def get_token() -> str:
    """OAuth2 client-credentials flow. Token is valid for ~30 minutes."""
    resp = requests.post(
        TOKEN_URL,
        data={
            "grant_type": "client_credentials",
            "client_id": os.environ["OPENSKY_CLIENT_ID"],
            "client_secret": os.environ["OPENSKY_CLIENT_SECRET"],
        },
        timeout=20,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]
def fetch_states(token: str, retries: int = 3) -> dict:
    headers = {"Authorization": f"Bearer {token}"}
    for attempt in range(1, retries + 1):
        resp = requests.get(STATES_URL, params=INDIA_BBOX,
                            headers=headers, timeout=30)
        if resp.status_code == 200:
            log.info("credits left: %s",
                     resp.headers.get("X-Rate-Limit-Remaining"))
            return resp.json()
        if resp.status_code == 429:
            wait = resp.headers.get("X-Rate-Limit-Retry-After-Seconds")
            log.error("Rate limit hit (429). Retry after %s s. Skipping.", wait)
            sys.exit(0)          # skip this run, next schedule will try again
        log.warning("Attempt %d failed: HTTP %d", attempt, resp.status_code)
        time.sleep(5 * attempt)  # simple backoff: 5s, 10s, 15s
    resp.raise_for_status()
def object_key(snapshot_ts: int) -> str:
    """Hive-style partitioned key: raw/opensky/date=YYYY-MM-DD/hour=HH/..."""
    dt = datetime.fromtimestamp(snapshot_ts, tz=timezone.utc)
    return (f"raw/opensky/date={dt:%Y-%m-%d}/hour={dt:%H}/"
            f"states_{dt:%Y%m%dT%H%M%SZ}.json.gz")
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--local", action="store_true",
                        help="save to ./data instead of S3")
    args = parser.parse_args()
    payload = fetch_states(get_token())
    states = payload.get("states") or []
    log.info("snapshot time=%s aircraft=%d", payload.get("time"), len(states))
    if not states:
        log.warning("Empty snapshot, nothing to save.")
        return
    key = object_key(payload["time"])
    body = gzip.compress(json.dumps(payload).encode("utf-8"))
    if args.local:
        path = Path("data") / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        log.info("saved %s (%d bytes)", path, len(body))
    else:
        import boto3
        boto3.client("s3").put_object(
            Bucket=os.environ["S3_BUCKET"], Key=key, Body=body,
            ContentType="application/gzip")
        log.info("uploaded s3://%s/%s", os.environ["S3_BUCKET"], key)
if __name__ == "__main__":
    main()