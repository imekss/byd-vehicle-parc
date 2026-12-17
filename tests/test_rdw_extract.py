"""Tests for the RDW extract. No test touches the network.

FakeSession stands in for requests.Session. Each test gives it a handler, a
function that receives the request and returns the response to give back.
"""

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
