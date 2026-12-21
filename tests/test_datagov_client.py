"""Tests for the API client. No real HTTP: a fake session returns saved responses."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import requests

from pipeline import config
from pipeline.extract.datagov_client import ApiError, DataGovClient, response_problems

FIXTURES = Path(__file__).parent / "fixtures"
KEY = "testkey123"


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class FakeResponse:
    def __init__(self, status: int = 200, body: dict | None = None, headers=None, bad_json=False):
        self.status_code = status
        self._body = body
        self.headers = headers or {}
        self._bad_json = bad_json
        self.text = json.dumps(body) if body is not None else "<html>oops</html>"

    def json(self) -> dict:
        if self._bad_json:
            raise requests.JSONDecodeError("Expecting value", self.text, 0)
        return copy.deepcopy(self._body)


class FakeSession:
    """Replies from a list (one per call) or from a function of the request params."""

    def __init__(self, replies):
        self.replies = replies
        self.calls: list[dict] = []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append({"url": url, "params": params, "headers": headers, "timeout": timeout})
        reply = self.replies(params) if callable(self.replies) else self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


class FakeTime:
    """A clock that only moves when the client sleeps, so tests run instantly."""

    def __init__(self):
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def make_client(replies):
    session, fake_time = FakeSession(replies), FakeTime()
    client = DataGovClient(KEY, session=session, sleep=fake_time.sleep, clock=fake_time.clock)
    return client, session, fake_time


def ok(body: dict | None = None) -> FakeResponse:
    return FakeResponse(200, body if body is not None else load("daily_page.json"))


# --- get_page ---------------------------------------------------------------


def test_sends_user_agent_key_format_and_timeout():
    client, session, _ = make_client([ok()])
    client.get_page(config.DAILY_RESOURCE_ID, {"limit": 10})
    call = session.calls[0]
    assert call["headers"]["User-Agent"] == config.USER_AGENT
    assert call["params"]["api-key"] == KEY
    assert call["params"]["format"] == "json"
    assert call["timeout"] == config.TIMEOUT_SECONDS
    assert call["url"].endswith(config.DAILY_RESOURCE_ID)


def test_retries_server_errors_with_exponential_backoff():
    client, session, fake_time = make_client([FakeResponse(500), FakeResponse(503), ok()])
    body = client.get_page(config.DAILY_RESOURCE_ID, {})
    assert body["status"] == "ok"
    assert len(session.calls) == 3
    assert fake_time.sleeps == [2, 4]


def test_waits_as_long_as_retry_after_says():
    client, _, fake_time = make_client([FakeResponse(429, headers={"Retry-After": "30"}), ok()])
    client.get_page(config.DAILY_RESOURCE_ID, {})
    assert fake_time.sleeps == [30]


def test_invalid_json_is_retried():
    client, session, _ = make_client([FakeResponse(200, bad_json=True), ok()])
    client.get_page(config.DAILY_RESOURCE_ID, {})
    assert len(session.calls) == 2


def test_wrong_key_fails_at_once():
    client, session, _ = make_client([FakeResponse(403, load("key_not_authorised.json"))])
    with pytest.raises(ApiError, match="Key not authorised"):
        client.get_page(config.DAILY_RESOURCE_ID, {})
    assert len(session.calls) == 1


def test_error_inside_a_200_response_is_an_error():
    client, session, _ = make_client([ok(load("error_in_200.json"))])
    with pytest.raises(ApiError, match="error in a 200 response"):
        client.get_page(config.DAILY_RESOURCE_ID, {})
    assert len(session.calls) == 1


def test_gives_up_after_max_attempts_and_hides_the_key():
    # A real ConnectionError message contains the request URL, key included.
    message = f"Max retries exceeded with url: /resource/x?api-key={KEY}&format=json"
    replies = [requests.ConnectionError(message) for _ in range(config.MAX_ATTEMPTS)]
    client, session, _ = make_client(replies)
    with pytest.raises(ApiError) as err:
        client.get_page(config.DAILY_RESOURCE_ID, {})
    assert len(session.calls) == config.MAX_ATTEMPTS
    assert KEY not in str(err.value)
    assert "***" in str(err.value)


def test_keeps_a_gap_between_requests():
    client, _, fake_time = make_client([ok(), ok()])
    client.get_page(config.DAILY_RESOURCE_ID, {})
    fake_time.now += 0.2  # the caller spends 0.2 s between the two requests
    client.get_page(config.DAILY_RESOURCE_ID, {})
    assert fake_time.sleeps == [pytest.approx(config.PAUSE_SECONDS - 0.2)]


# --- response_problems ------------------------------------------------------


def test_complete_response_has_no_problems():
    assert response_problems(load("daily_page.json")) == []


def test_repeated_row_is_reported():
    assert response_problems(load("daily_page_repeated_row.json")) == ["1 repeated rows"]


def test_missing_rows_are_reported():
    assert response_problems(load("daily_page_missing_rows.json")) == ["got 3 rows but total is 5"]


# --- fetch_all --------------------------------------------------------------


def page_with(n_rows: int, total: int | None = None) -> dict:
    """The real 3-row page, cut to n_rows, with 'total' set."""
    body = load("daily_page.json")
    body["records"] = body["records"][:n_rows]
    body["count"] = n_rows
    body["total"] = n_rows if total is None else total
    return body


def test_small_query_is_one_request():
    client, session, _ = make_client([ok()])
    result = client.fetch_all(config.DAILY_RESOURCE_ID, {"commodity": "Tomato"})
    assert result.requests_made == 1
    assert len(result.records) == 3
    assert result.problems == []
    assert session.calls[0]["params"]["filters[commodity]"] == "Tomato"
    assert "offset" not in session.calls[0]["params"]


def split_replies(total: int, rows_by_state: dict[str, int]):
    """First request reports `total`; each state then returns its own rows."""

    def reply(params):
        state = params.get("filters[state.keyword]")
        if state is None:
            return ok(page_with(min(total, config.PAGE_SIZE), total=total))
        n = rows_by_state.get(state, 0)
        return ok(page_with(n))

    return reply


def test_big_query_is_split_by_state(monkeypatch):
    monkeypatch.setattr(config, "PAGE_SIZE", 3)
    client, session, _ = make_client(split_replies(total=4, rows_by_state={"A": 3, "B": 1}))
    result = client.fetch_all(
        config.DAILY_RESOURCE_ID, {"commodity": "Tomato"}, "state.keyword", ["A", "B", "C"]
    )
    assert result.requests_made == 4  # the first request + one per state
    assert len(result.records) == 4
    assert result.problems == []
    # State C had no rows, so it isn't kept; nothing was paged with offset.
    assert [r["params"]["filters[state.keyword]"] for r in result.responses] == ["A", "B"]
    assert all("offset" not in call["params"] for call in session.calls)


def test_split_that_misses_rows_is_reported(monkeypatch):
    monkeypatch.setattr(config, "PAGE_SIZE", 3)
    # API says 5 rows, but the listed states only add up to 4: a state is missing.
    client, _, _ = make_client(split_replies(total=5, rows_by_state={"A": 3, "B": 1}))
    result = client.fetch_all(
        config.DAILY_RESOURCE_ID, {"commodity": "Tomato"}, "state.keyword", ["A", "B"]
    )
    assert len(result.problems) == 1
    assert "got 4 rows altogether, API total is 5" in result.problems[0]
    assert "missing from the split list" in result.problems[0]
