"""Client for the RDW open data API (the Dutch vehicle register)."""

import logging
import os
import time

import requests

BASE_URL = "https://opendata.rdw.nl/resource"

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
