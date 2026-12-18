"""Tests for the RDW extract. No test touches the network.

FakeSession stands in for requests.Session. Each test gives it a handler, a
function that receives the request and returns the response to give back.
"""

import gzip
import json
import re
from collections import Counter

import pytest
import requests

import rdw_extract


class FakeResponse:
    def __init__(self, payload=None, status_code=200, headers=None):
        self.payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        return self.payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, handler):
        self.handler = handler
        self.calls = []  # the params of every request, in order

    def get(self, url, params=None, timeout=None):
        self.calls.append(params)
        result = self.handler(url, params)
        if isinstance(result, Exception):
            raise result
        return result


def answers(*results):
    """A handler that gives back the listed results one after another."""
    queue = list(results)
    return lambda url, params: queue.pop(0)


def fake_rdw(vehicles, fuel=()):
    """A handler that behaves like the RDW API for the given rows."""
    def handler(url, params):
        asked = set(re.findall(r"'([^']+)'", params["$where"]))
        if rdw_extract.FUEL_DATASET in url:
            return FakeResponse([row for row in fuel if row["kenteken"] in asked])
        matching = [row for row in vehicles if row["merk"] in asked]
        if "$group" in params:
            per_brand = Counter(row["merk"] for row in matching)
            return FakeResponse(
                [{"merk": brand, "vehicles": str(count)} for brand, count in per_brand.items()],
                headers={"Last-Modified": "Wed, 16 Dec 2026 06:50:41 GMT"},
            )
        start = params["$offset"]
        return FakeResponse(matching[start:start + params["$limit"]])
    return handler


def vehicle_rows(count, brand="BYD", first=1):
    """Vehicle rows with plates P0001, P0002, ... as the API returns them."""
    return [{"kenteken": f"P{number:04d}", "merk": brand} for number in range(first, first + count)]


@pytest.fixture
def sleeps(monkeypatch):
    """Replace time.sleep so retry tests run instantly, and record the waits."""
    waits = []
    monkeypatch.setattr(rdw_extract.time, "sleep", waits.append)
    return waits


# --- get: retry and backoff ---------------------------------------------------

def test_get_returns_the_response_when_the_first_attempt_succeeds(sleeps):
    session = FakeSession(answers(FakeResponse([{"a": "1"}])))

    response = rdw_extract.get(session, "some-dataset", {})

    assert response.json() == [{"a": "1"}]
    assert sleeps == []


def test_get_retries_after_a_server_error_with_growing_waits(sleeps):
    session = FakeSession(answers(
        FakeResponse(status_code=503),
        FakeResponse(status_code=500),
        FakeResponse([{"a": "1"}]),
    ))

    response = rdw_extract.get(session, "some-dataset", {})

    assert response.json() == [{"a": "1"}]
    assert sleeps == [2, 4]


def test_get_retries_after_a_timeout_and_when_throttled(sleeps):
    session = FakeSession(answers(
        requests.Timeout("too slow"),
        FakeResponse(status_code=429),
        FakeResponse([]),
    ))

    rdw_extract.get(session, "some-dataset", {})

    assert len(session.calls) == 3


def test_get_fails_loudly_after_the_last_attempt(sleeps):
    session = FakeSession(lambda url, params: FakeResponse(status_code=503))

    with pytest.raises(rdw_extract.ExtractError, match="failed after 5 attempts"):
        rdw_extract.get(session, "some-dataset", {})

    assert len(session.calls) == 5
    assert sleeps == [2, 4, 8, 16]  # no wait after the last attempt


def test_get_does_not_retry_a_bad_request(sleeps):
    session = FakeSession(lambda url, params: FakeResponse(status_code=400))

    with pytest.raises(requests.HTTPError):
        rdw_extract.get(session, "some-dataset", {})

    assert len(session.calls) == 1


# --- new_session: optional app token -------------------------------------------

def test_app_token_is_sent_only_when_the_variable_is_set(monkeypatch):
    monkeypatch.delenv("RDW_APP_TOKEN", raising=False)
    assert "X-App-Token" not in rdw_extract.new_session().headers

    monkeypatch.setenv("RDW_APP_TOKEN", "test-token")
    assert rdw_extract.new_session().headers["X-App-Token"] == "test-token"


# --- vehicles: count, paging and reconciliation --------------------------------

def test_brands_are_read_from_the_merk_column_of_a_file(tmp_path):
    path = tmp_path / "brands.csv"
    path.write_text("merk,brand\nTESLA,Tesla\nTESLA MOTORS,Tesla\nLYNK&CO,Lynk & Co\n")

    assert rdw_extract.read_brands(path) == ["TESLA", "TESLA MOTORS", "LYNK&CO"]


def test_a_brands_file_without_brands_or_with_a_repeated_brand_is_refused(tmp_path):
    path = tmp_path / "brands.csv"

    path.write_text("merk,brand\n")
    with pytest.raises(rdw_extract.ExtractError, match="lists no brands"):
        rdw_extract.read_brands(path)

    path.write_text("merk,brand\nTESLA,Tesla\nTESLA,Tesla Motors\n")
    with pytest.raises(rdw_extract.ExtractError, match="more than once"):
        rdw_extract.read_brands(path)


def test_brand_filter_lists_the_brands_and_doubles_a_quote():
    assert rdw_extract.brand_filter(["BYD"]) == "merk in ('BYD')"
    assert rdw_extract.brand_filter(["TESLA", "LYNK&CO"]) == "merk in ('TESLA','LYNK&CO')"
    assert rdw_extract.brand_filter(["O'NEIL"]) == "merk in ('O''NEIL')"


def test_vehicle_counts_return_the_count_per_brand_and_the_refresh_time():
    vehicles = vehicle_rows(7) + vehicle_rows(2, brand="TESLA", first=8)
    session = FakeSession(fake_rdw(vehicles))

    counts, refreshed_at = rdw_extract.fetch_vehicle_counts(session, ["BYD", "TESLA", "NO_SUCH_BRAND"])

    assert counts == {"BYD": 7, "TESLA": 2}  # an unknown brand is simply absent
    assert refreshed_at == "2026-12-16T06:50:41+00:00"
    assert session.calls == [{
        "$select": "merk, count(*) as vehicles",
        "$where": "merk in ('BYD','TESLA','NO_SUCH_BRAND')",
        "$group": "merk",
    }]


def test_vehicles_are_fetched_page_by_page_in_plate_order(monkeypatch):
    monkeypatch.setattr(rdw_extract, "PAGE_SIZE", 3)
    session = FakeSession(fake_rdw(vehicle_rows(7)))

    rows = rdw_extract.fetch_vehicles(session, ["BYD"])

    assert rows == vehicle_rows(7)
    assert [call["$offset"] for call in session.calls] == [0, 3, 6]
    assert all(call["$order"] == "kenteken" for call in session.calls)
    assert all(call["$where"] == "merk in ('BYD')" for call in session.calls)
    assert all("$select" not in call for call in session.calls)  # the rows as the API gives them


def test_system_fields_are_asked_for_only_on_request():
    session = FakeSession(fake_rdw(vehicle_rows(2)))

    rdw_extract.fetch_vehicles(session, ["BYD"], system_fields=True)

    assert session.calls[0]["$select"] == ":*, *"


def test_paging_stops_when_the_total_is_a_multiple_of_the_page_size(monkeypatch):
    monkeypatch.setattr(rdw_extract, "PAGE_SIZE", 3)
    session = FakeSession(fake_rdw(vehicle_rows(6)))

    rows = rdw_extract.fetch_vehicles(session, ["BYD"])

    assert len(rows) == 6
    assert len(session.calls) == 3  # two full pages, then an empty one


def test_check_passes_when_rows_match_the_api_count():
    rdw_extract.check_vehicles(vehicle_rows(4), api_count=4)


def test_check_fails_when_rows_do_not_match_the_api_count():
    with pytest.raises(rdw_extract.ExtractError, match="fetched 4 vehicles but the API counted 5"):
        rdw_extract.check_vehicles(vehicle_rows(4), api_count=5)


def test_check_fails_on_duplicate_plates():
    rows = vehicle_rows(3) + vehicle_rows(1)

    with pytest.raises(rdw_extract.ExtractError, match="1 duplicate licence plates"):
        rdw_extract.check_vehicles(rows, api_count=4)


# --- fuel: batches of plates ----------------------------------------------------

def test_fuel_is_fetched_in_batches_of_plates(monkeypatch):
    monkeypatch.setattr(rdw_extract, "FUEL_BATCH_SIZE", 2)
    fuel = [
        {"kenteken": "P0001", "brandstof_omschrijving": "Elektriciteit"},
        {"kenteken": "P0002", "brandstof_omschrijving": "Elektriciteit"},
        {"kenteken": "P0002", "brandstof_omschrijving": "Benzine"},
        {"kenteken": "P0005", "brandstof_omschrijving": "Elektriciteit"},
        {"kenteken": "X9999", "brandstof_omschrijving": "Diesel"},  # not asked for
    ]
    session = FakeSession(fake_rdw([], fuel))

    rows = rdw_extract.fetch_fuel(session, ["P0001", "P0002", "P0003", "P0004", "P0005"])

    assert rows == fuel[:4]
    assert [call["$where"] for call in session.calls] == [
        "kenteken in ('P0001','P0002')",
        "kenteken in ('P0003','P0004')",
        "kenteken in ('P0005')",
    ]


def test_fuel_fetch_fails_when_a_batch_reaches_the_row_limit(monkeypatch):
    monkeypatch.setattr(rdw_extract, "FUEL_ROW_LIMIT", 2)
    fuel = [{"kenteken": "P0001"}, {"kenteken": "P0001"}]
    session = FakeSession(fake_rdw([], fuel))

    with pytest.raises(rdw_extract.ExtractError, match="row limit"):
        rdw_extract.fetch_fuel(session, ["P0001"])


# --- run: files, manifest, idempotency ------------------------------------------

def read_rows(path):
    with gzip.open(path, "rt", encoding="utf-8") as file:
        return [json.loads(line) for line in file]


def test_run_writes_the_snapshot_files_and_a_manifest(tmp_path, monkeypatch):
    monkeypatch.setattr(rdw_extract, "PAGE_SIZE", 2)
    vehicles = vehicle_rows(5)
    fuel = [
        {"kenteken": "P0001", "brandstof_omschrijving": "Elektriciteit"},
        {"kenteken": "P0002", "brandstof_omschrijving": "Elektriciteit"},
        {"kenteken": "P0002", "brandstof_omschrijving": "Benzine"},
    ]
    session = FakeSession(fake_rdw(vehicles, fuel))

    manifest = rdw_extract.run(session, tmp_path, "2026-12-17", ["BYD"])

    day = "snapshot_date=2026-12-17"
    assert read_rows(tmp_path / "vehicles" / day / "vehicles.json.gz") == vehicles
    assert read_rows(tmp_path / "fuel" / day / "fuel.json.gz") == fuel
    assert json.loads((tmp_path / "manifests" / day / "manifest.json").read_text()) == manifest
    assert manifest["snapshot_date"] == "2026-12-17"
    assert manifest["brand"] == "BYD"
    assert manifest["source_refreshed_at"] == "2026-12-16T06:50:41+00:00"
    assert manifest["vehicles_api_count"] == 5
    assert manifest["vehicles_rows_written"] == 5
    assert manifest["fuel_rows_written"] == 3
    assert manifest["vehicles_without_fuel_rows"] == 3


def test_a_second_run_on_the_same_day_replaces_the_files(tmp_path):
    rdw_extract.run(FakeSession(fake_rdw(vehicle_rows(5))), tmp_path, "2026-12-17", ["BYD"])
    rdw_extract.run(FakeSession(fake_rdw(vehicle_rows(4))), tmp_path, "2026-12-17", ["BYD"])

    day = "snapshot_date=2026-12-17"
    assert read_rows(tmp_path / "vehicles" / day / "vehicles.json.gz") == vehicle_rows(4)
    assert [path.name for path in tmp_path.glob("vehicles/*")] == [day]


def test_run_writes_nothing_when_the_count_does_not_match(tmp_path):
    def one_row_short(url, params):
        response = fake_rdw(vehicle_rows(5))(url, params)
        if "$group" not in params:
            response.payload = response.payload[:-1]
        return response

    with pytest.raises(rdw_extract.ExtractError, match="fetched 4 vehicles but the API counted 5"):
        rdw_extract.run(FakeSession(one_row_short), tmp_path, "2026-12-17", ["BYD"])

    assert list(tmp_path.iterdir()) == []


def test_run_fails_when_the_brand_has_no_vehicles(tmp_path):
    session = FakeSession(fake_rdw([]))

    with pytest.raises(rdw_extract.ExtractError, match="no vehicles of brand 'NO_SUCH_BRAND'"):
        rdw_extract.run(session, tmp_path, "2026-12-17", ["NO_SUCH_BRAND"])

    assert list(tmp_path.iterdir()) == []
    assert len(session.calls) == 1  # stopped after the count request


def test_run_writes_several_brands_into_one_snapshot(tmp_path):
    vehicles = vehicle_rows(3) + vehicle_rows(2, brand="TESLA", first=4)
    session = FakeSession(fake_rdw(vehicles + vehicle_rows(1, brand="VOLVO", first=6)))

    manifest = rdw_extract.run(session, tmp_path, "2026-12-17", ["BYD", "TESLA"])

    day = "snapshot_date=2026-12-17"
    assert read_rows(tmp_path / "vehicles" / day / "vehicles.json.gz") == vehicles
    assert manifest["brand"] == "BYD, TESLA"
    assert manifest["vehicles_api_count"] == 5


def test_run_fails_when_one_of_several_brands_has_no_vehicles(tmp_path):
    session = FakeSession(fake_rdw(vehicle_rows(3)))

    with pytest.raises(rdw_extract.ExtractError, match="no vehicles of brand 'TESLLA'"):
        rdw_extract.run(session, tmp_path, "2026-12-17", ["BYD", "TESLLA"])

    assert list(tmp_path.iterdir()) == []
