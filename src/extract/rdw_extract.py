"""Daily extract of one brand's vehicles from the RDW open data API.

RDW is the Dutch vehicle register. The script fetches every vehicle of the
brand, then the fuel rows of those vehicles, reconciles the result with the
API's own count, and writes one snapshot per day:

    <output-dir>/vehicles/snapshot_date=YYYY-MM-DD/vehicles.json.gz
    <output-dir>/fuel/snapshot_date=YYYY-MM-DD/fuel.json.gz
    <output-dir>/manifests/snapshot_date=YYYY-MM-DD/manifest.json

Rows are written exactly as the API returns them, one JSON object per line.
Nothing is written unless the checks pass, and a second run on the same day
replaces that day's files.

Usage:
    python rdw_extract.py --output-dir data/landing
"""

import argparse
import gzip
import json
import logging
import os
import time
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests

BASE_URL = "https://opendata.rdw.nl/resource"
VEHICLES_DATASET = "m9d7-ebf2"  # one row per registered vehicle, key: kenteken
FUEL_DATASET = "8ys7-d773"  # one row per vehicle and fuel, no brand column

PAGE_SIZE = 5000
# The fuel dataset can only be filtered by plate, and the plates travel in the
# URL. 1,000 plates per request works and 2,000 is refused as too long.
FUEL_BATCH_SIZE = 500
# Without $limit the API returns 1,000 rows at most. A vehicle has one to three
# fuel rows, so this leaves room.
FUEL_ROW_LIMIT = 10 * FUEL_BATCH_SIZE

TIMEOUT_SECONDS = 60
MAX_ATTEMPTS = 5
BACKOFF_SECONDS = 2  # wait 2, 4, 8, 16 seconds between attempts

log = logging.getLogger("rdw_extract")


class ExtractError(RuntimeError):
    """The extract cannot continue. The job must fail, not load partial data."""


def new_session():
    """One HTTP session for the whole run, so the connection is reused.

    The API works without a key. An app token only avoids throttling. If the
    environment variable RDW_APP_TOKEN is set, it is sent with every request.
    """
    session = requests.Session()
    token = os.environ.get("RDW_APP_TOKEN")
    if token:
        session.headers["X-App-Token"] = token
    return session


def get(session, dataset, params):
    """GET one page of a dataset, retrying when the failure may be temporary.

    Retried:     timeouts, connection errors, HTTP 5xx and 429 (throttled).
    Not retried: other 4xx. Those mean the request itself is wrong, and
                 sending it again would fail the same way.
    """
    url = f"{BASE_URL}/{dataset}.json"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = session.get(url, params=params, timeout=TIMEOUT_SECONDS)
            if response.status_code < 500 and response.status_code != 429:
                response.raise_for_status()
                return response
            problem = f"HTTP {response.status_code}"
        except (requests.Timeout, requests.ConnectionError) as error:
            problem = repr(error)

        if attempt < MAX_ATTEMPTS:
            wait = BACKOFF_SECONDS * 2 ** (attempt - 1)
            log.warning(
                "%s: attempt %d of %d failed (%s), retrying in %d s",
                dataset, attempt, MAX_ATTEMPTS, problem, wait,
            )
            time.sleep(wait)

    raise ExtractError(f"{url} failed after {MAX_ATTEMPTS} attempts: {problem}")


def fetch_vehicle_count(session, brand):
    """Ask the API how many vehicles the brand has, and when the data was loaded.

    The count is the control total: the rows fetched afterwards must add up to it.
    The Last-Modified header is the time RDW last refreshed the dataset. It is
    kept so that a day on which the register was not refreshed stays visible.
    """
    response = get(session, VEHICLES_DATASET, {"$select": "count(*)", "merk": brand})
    count = int(response.json()[0]["count"])
    last_modified = response.headers.get("Last-Modified")
    refreshed_at = parsedate_to_datetime(last_modified).isoformat() if last_modified else None
    return count, refreshed_at


def fetch_vehicles(session, brand):
    """Fetch every vehicle of the brand, one page at a time.

    Pages are ordered by licence plate. Without a fixed order the API may
    return the same row on two pages and skip another.
    """
    rows = []
    while True:
        params = {
            "merk": brand,
            "$order": "kenteken",
            "$limit": PAGE_SIZE,
            "$offset": len(rows),
        }
        page = get(session, VEHICLES_DATASET, params).json()
        rows.extend(page)
        log.info("vehicles: page of %d rows, %d rows so far", len(page), len(rows))
        if len(page) < PAGE_SIZE:  # a short page is the last page
            return rows


def check_vehicles(rows, api_count):
    """Reconcile the fetched rows with the API's own count before anything is written."""
    if len(rows) != api_count:
        raise ExtractError(f"fetched {len(rows)} vehicles but the API counted {api_count}")
    plates = {row["kenteken"] for row in rows}
    if len(plates) != len(rows):
        raise ExtractError(f"{len(rows) - len(plates)} duplicate licence plates in the fetched rows")


def fetch_fuel(session, plates):
    """Fetch the fuel rows of the given vehicles, a batch of plates at a time.

    A plug-in hybrid has two rows (electricity and petrol), a battery-electric
    car has one. Some vehicles have none; that is counted, not treated as an error.
    """
    rows = []
    for start in range(0, len(plates), FUEL_BATCH_SIZE):
        batch = plates[start:start + FUEL_BATCH_SIZE]
        quoted = ",".join(f"'{plate}'" for plate in batch)
        params = {
            "$where": f"kenteken in ({quoted})",
            "$order": "kenteken, brandstof_volgnummer",
            "$limit": FUEL_ROW_LIMIT,
        }
        page = get(session, FUEL_DATASET, params).json()
        if len(page) >= FUEL_ROW_LIMIT:
            raise ExtractError("a fuel batch reached the row limit, so rows may be missing")
        rows.extend(page)
    log.info("fuel: %d rows for %d vehicles", len(rows), len(plates))
    return rows


def write_rows(rows, path):
    """Write rows as gzip-compressed JSON lines, replacing any earlier file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as file:
        for row in rows:
            file.write(json.dumps(row, ensure_ascii=False) + "\n")


def run(session, output_dir, snapshot_date, brand):
    """Fetch, check, then write. Returns the manifest of the snapshot."""
    started = time.monotonic()
    log.info("start: brand=%s snapshot_date=%s output_dir=%s", brand, snapshot_date, output_dir)

    api_count, source_refreshed_at = fetch_vehicle_count(session, brand)
    log.info("API count: %d vehicles, register refreshed at %s", api_count, source_refreshed_at)
    if api_count == 0:
        # Zero rows would reconcile with a zero count, and the empty snapshot
        # would then become the "current parc" downstream.
        raise ExtractError(f"the API has no vehicles of brand {brand!r}")

    # Everything is fetched and checked in memory first (about 22,000 rows),
    # so a failed run never leaves a half-written snapshot behind.
    vehicles = fetch_vehicles(session, brand)
    check_vehicles(vehicles, api_count)
    plates = [row["kenteken"] for row in vehicles]
    fuel = fetch_fuel(session, plates)
    plates_with_fuel = {row["kenteken"] for row in fuel}

    partition = f"snapshot_date={snapshot_date}"
    write_rows(vehicles, output_dir / "vehicles" / partition / "vehicles.json.gz")
    write_rows(fuel, output_dir / "fuel" / partition / "fuel.json.gz")

    manifest = {
        "snapshot_date": str(snapshot_date),
        "brand": brand,
        "extracted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source_refreshed_at": source_refreshed_at,
        "vehicles_api_count": api_count,
        "vehicles_rows_written": len(vehicles),
        "fuel_rows_written": len(fuel),
        "vehicles_without_fuel_rows": len(plates) - len(plates_with_fuel),
        "duration_seconds": round(time.monotonic() - started, 1),
    }
    # The manifest is written last: if it exists, the snapshot is complete.
    manifest_path = output_dir / "manifests" / partition / "manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    log.info(
        "done: %d vehicles and %d fuel rows written in %.1f s",
        len(vehicles), len(fuel), manifest["duration_seconds"],
    )
    return manifest


def main():
    parser = argparse.ArgumentParser(description="Extract one brand's vehicles from the RDW open data API.")
    parser.add_argument(
        "--output-dir", required=True, type=Path,
        help="folder for the snapshot files, locally or a Unity Catalog volume path",
    )
    parser.add_argument(
        "--snapshot-date", type=date.fromisoformat, default=datetime.now(timezone.utc).date(),
        help="label of this snapshot, YYYY-MM-DD, default today in UTC. "
             "The API only serves the register as it is now, so this cannot fetch a past day.",
    )
    parser.add_argument("--brand", default="BYD", help="value of the 'merk' column to extract")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(new_session(), args.output_dir, args.snapshot_date, args.brand)


if __name__ == "__main__":
    main()
