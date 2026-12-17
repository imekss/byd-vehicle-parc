"""Client for the RDW open data API (the Dutch vehicle register)."""

import logging
import os
import time
from email.utils import parsedate_to_datetime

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
