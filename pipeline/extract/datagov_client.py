"""Client for the data.gov.in resource API, shaped by what Stage 0 found.

- Every request sends the project's User-Agent: the default python-requests one
  got no response at all.
- Errors can come back as HTTP 200 with "status": "error", so the body is checked.
- Offset paging loses rows on this API, so this client never pages. fetch_all()
  splits a query by a field (such as state) until each part fits in one page,
  then checks every part against the 'total' the API reports.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

import requests

from pipeline import config

RETRY_STATUSES = {429, 500, 502, 503, 504}


class ApiError(Exception):
    """A request failed in a way that retrying didn't fix."""


@dataclass
class FetchResult:
    """Raw responses for one query, plus anything that looked wrong."""

    total: int  # rows the API says the whole query has
    responses: list[dict] = field(default_factory=list)  # [{"params": ..., "response": ...}]
    problems: list[str] = field(default_factory=list)
    requests_made: int = 0

    @property
    def records(self) -> list[dict]:
        return [r for item in self.responses for r in item["response"].get("records", [])]


def response_problems(body: dict) -> list[str]:
    """Compare one response with its own 'total': rows missing or repeated."""
    records = body.get("records", [])
    total = int(body.get("total", 0))
    unique = len({json.dumps(r, sort_keys=True) for r in records})
    problems = []
    if len(records) != total:
        problems.append(f"got {len(records)} rows but total is {total}")
    if unique != len(records):
        problems.append(f"{len(records) - unique} repeated rows")
    return problems


class DataGovClient:
    """Makes the requests. `session`, `sleep` and `clock` can be swapped in tests."""

    def __init__(
        self,
        api_key: str,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.api_key = api_key
        self.session = session or requests.Session()
        self._sleep = sleep
        self._clock = clock
        self._last_request_at: float | None = None

    def _redact(self, text: str) -> str:
        # Connection errors include the full URL, and the URL contains the key.
        return text.replace(self.api_key, "***")

    def _wait_turn(self) -> None:
        """Keep at least PAUSE_SECONDS between the start of two requests."""
        if self._last_request_at is not None:
            gap = config.PAUSE_SECONDS - (self._clock() - self._last_request_at)
            if gap > 0:
                self._sleep(gap)
        self._last_request_at = self._clock()

    def get_page(self, resource_id: str, params: dict[str, str | int]) -> dict:
        """One GET with a timeout, retries and exponential backoff.

        Retries network errors, invalid JSON, 429 and 5xx. Fails at once on other
        HTTP errors (a wrong key gives 403) and on errors inside a 200 response.
        """
        url = config.API_BASE_URL + resource_id
        query = {"api-key": self.api_key, "format": "json", **params}
        headers = {"User-Agent": config.USER_AGENT}
        error = ""
        for attempt in range(1, config.MAX_ATTEMPTS + 1):
            wait = 2**attempt  # 2, 4, 8, 16 seconds
            self._wait_turn()
            try:
                resp = self.session.get(
                    url, params=query, headers=headers, timeout=config.TIMEOUT_SECONDS
                )
                if resp.status_code == 200:
                    body = resp.json()
                    if body.get("status") != "ok":
                        raise ApiError(f"error in a 200 response: {str(body.get('message'))[:200]}")
                    return body
                if resp.status_code not in RETRY_STATUSES:
                    text = " ".join(resp.text[:200].split())
                    raise ApiError(f"HTTP {resp.status_code}: {self._redact(text)}")
                error = f"HTTP {resp.status_code}"
                retry_after = resp.headers.get("Retry-After", "")
                if retry_after.isdigit():
                    wait = max(wait, int(retry_after))
            except requests.RequestException as exc:  # timeouts, connection errors, bad JSON
                error = self._redact(f"{type(exc).__name__}: {exc}")
            if attempt < config.MAX_ATTEMPTS:
                print(f"    attempt {attempt} failed ({error}), retry in {wait}s")
                self._sleep(wait)
        raise ApiError(f"gave up after {config.MAX_ATTEMPTS} attempts: {error}")

    def fetch_all(
        self,
        resource_id: str,
        filters: dict[str, str],
        split_field: str | None = None,
        split_values: Iterable[str] = (),
    ) -> FetchResult:
        """Every row matching `filters`, using only single-page requests.

        If the query has more than PAGE_SIZE rows, it's asked again once per value
        of `split_field` (e.g. each state) and the parts are kept instead.
        """
        params: dict[str, str | int] = {f"filters[{k}]": v for k, v in filters.items()}
        params["limit"] = config.PAGE_SIZE
        first = self.get_page(resource_id, params)
        result = FetchResult(total=int(first.get("total", 0)), requests_made=1)

        if result.total <= config.PAGE_SIZE or split_field is None:
            result.responses.append({"params": params, "response": first})
        else:
            for value in split_values:
                part = {**params, f"filters[{split_field}]": value}
                body = self.get_page(resource_id, part)
                result.requests_made += 1
                if int(body.get("total", 0)) > 0:
                    result.responses.append({"params": part, "response": body})

        for item in result.responses:
            where = item["params"].get(f"filters[{split_field}]", "whole query")
            result.problems += [f"{where}: {p}" for p in response_problems(item["response"])]
        if len(result.records) != result.total:
            hint = f" (a {split_field} value missing from the split list?)" if split_field else ""
            result.problems.append(
                f"got {len(result.records)} rows altogether, API total is {result.total}{hint}"
            )
        return result
