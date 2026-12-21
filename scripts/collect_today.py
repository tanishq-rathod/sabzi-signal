"""Collect today's daily-feed prices for our commodities and save the raw API responses.

Standalone (needs only requests), so daily data can start piling up before the
database and Airflow exist. Each run gets its own folder and never overwrites
an earlier one:

    data/raw/source=daily/date=YYYY-MM-DD/run=YYYYMMDDTHHMMSSZ/
        Tomato.json, Green_Chilli.json, ...   API responses for that commodity, unchanged
        manifest.json                         written last: requests, row counts, problems

The date in the path is the arrival_date in the data, not the day the script ran,
because the feed can still show yesterday's date after midnight.

Run from the repo root:  .venv\\Scripts\\python.exe -m scripts.collect_today
Exit code 0 = all checks passed, 1 = something is missing (see manifest.json).
"""

from __future__ import annotations

import json
import sys
import time
from collections import Counter
from datetime import date, datetime, timezone

import requests

from pipeline import config

RETRY_STATUSES = {429, 500, 502, 503, 504}


class ApiError(Exception):
    """The API failed in a way that retrying didn't fix."""


def redact(text: str, key: str) -> str:
    """Hide the API key, e.g. in a URL that ends up inside an exception message."""
    return text.replace(key, "***")


def get_page(key: str, params: dict[str, str | int]) -> dict:
    """One GET to the daily resource, with a timeout, retries and backoff.

    Retries network errors, bad JSON, 429 and 5xx. Stops at once on other HTTP
    errors (a wrong key gives 403) and on errors reported inside a 200 response.
    """
    url = config.API_BASE_URL + config.DAILY_RESOURCE_ID
    query = {"api-key": key, "format": "json", **params}
    headers = {"User-Agent": config.USER_AGENT}
    error = ""
    for attempt in range(1, config.MAX_ATTEMPTS + 1):
        wait = 2**attempt  # 2, 4, 8, 16 seconds
        try:
            resp = requests.get(url, params=query, headers=headers, timeout=config.TIMEOUT_SECONDS)
            if resp.status_code == 200:
                body = resp.json()
                if body.get("status") != "ok":
                    raise ApiError(f"error inside a 200 response: {str(body.get('message'))[:200]}")
                time.sleep(config.PAUSE_SECONDS)
                return body
            if resp.status_code not in RETRY_STATUSES:
                text = " ".join(resp.text[:200].split())  # one line, for logs
                raise ApiError(f"HTTP {resp.status_code}: {redact(text, key)}")
            error = f"HTTP {resp.status_code}"
            retry_after = resp.headers.get("Retry-After", "")
            if retry_after.isdigit():
                wait = max(wait, int(retry_after))
        except requests.RequestException as exc:  # includes timeouts and bad JSON
            error = redact(f"{type(exc).__name__}: {exc}", key)
        if attempt < config.MAX_ATTEMPTS:
            print(f"    {error}, retrying in {wait}s")
            time.sleep(wait)
    raise ApiError(f"gave up after {config.MAX_ATTEMPTS} attempts: {error}")


def response_problems(body: dict) -> list[str]:
    """Compare one response with its own 'total': missing or repeated rows."""
    records = body.get("records", [])
    total = int(body.get("total", 0))
    unique = len({json.dumps(r, sort_keys=True) for r in records})
    problems = []
    if len(records) != total:
        problems.append(f"got {len(records)} rows but total is {total}")
    if unique != len(records):
        problems.append(f"{len(records) - unique} repeated rows")
    return problems


def fetch_commodity(key: str, commodity: str) -> tuple[list[dict], dict]:
    """Every row for one commodity, using only single-page requests.

    Paging with offset silently loses rows on this API (docs/incidents/), so a
    commodity with more than one page of rows is fetched state by state instead.
    """
    params: dict[str, str | int] = {"filters[commodity]": commodity, "limit": config.PAGE_SIZE}
    first = get_page(key, params)
    total = int(first.get("total", 0))
    split = total > config.PAGE_SIZE

    saved = []
    if not split:
        saved.append({"params": params, "response": first})
    else:
        for state in config.STATES:
            state_params = {**params, "filters[state.keyword]": state}
            body = get_page(key, state_params)
            if int(body.get("total", 0)) > 0:
                saved.append({"params": state_params, "response": body})

    problems = []
    for item in saved:
        label = item["params"].get("filters[state.keyword]", "all states")
        problems += [f"{commodity} / {label}: {p}" for p in response_problems(item["response"])]
    rows = [r for item in saved for r in item["response"].get("records", [])]
    if len(rows) != total:
        hint = " (a state name missing from config.STATES?)" if split else ""
        problems.append(f"{commodity}: saved {len(rows)} rows, API total is {total}{hint}")

    summary = {
        "filter_total": total,
        "split_by_state": split,
        "requests": 1 + (len(config.STATES) if split else 0),
        "rows_saved": len(rows),
        # The filter matches words, so this shows how many rows are really this commodity.
        "rows_with_exact_name": sum(1 for r in rows if r.get("commodity") == commodity),
        "problems": problems,
    }
    return saved, summary


def partition_date(arrival_dates: Counter) -> date:
    """The most common arrival_date in the data; today's date if there's nothing usable."""
    for value, _count in arrival_dates.most_common():
        try:
            return datetime.strptime(str(value), "%d/%m/%Y").date()
        except ValueError:
            continue
    return date.today()


def main() -> int:
    key = config.api_key()
    started = datetime.now(timezone.utc)
    run_id = started.strftime("%Y%m%dT%H%M%SZ")
    print(f"run {run_id}")

    results: dict[str, list[dict]] = {}
    summaries: dict[str, dict] = {}
    for commodity in config.COMMODITIES:
        print(f"  {commodity}")
        try:
            results[commodity], summaries[commodity] = fetch_commodity(key, commodity)
        except ApiError as exc:
            results[commodity] = []
            summaries[commodity] = {"rows_saved": 0, "problems": [f"{commodity}: {exc}"]}
        s = summaries[commodity]
        print(f"    {s['rows_saved']} rows saved" + (" (split by state)" if s.get("split_by_state") else ""))

    rows = [r for saved in results.values() for item in saved for r in item["response"]["records"]]
    arrival_dates = Counter(r.get("arrival_date") for r in rows)
    problems = [p for s in summaries.values() for p in s["problems"]]
    if len(arrival_dates) > 1:
        problems.append(f"more than one arrival_date in the feed: {dict(arrival_dates)}")
    status = "complete" if not problems else ("incomplete" if rows else "failed")

    feed_date = partition_date(arrival_dates)
    run_dir = config.RAW_DIR / "source=daily" / f"date={feed_date.isoformat()}" / f"run={run_id}"
    run_dir.mkdir(parents=True)
    for commodity, saved in results.items():
        path = run_dir / f"{commodity.replace(' ', '_')}.json"
        path.write_text(json.dumps(saved, ensure_ascii=False), encoding="utf-8")

    first_response = next((i["response"] for saved in results.values() for i in saved), {})
    manifest = {
        "run_id": run_id,
        "source": "daily_api",
        "resource_id": config.DAILY_RESOURCE_ID,
        "started_at": started.isoformat(timespec="seconds"),
        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "status": status,
        "rows_saved": len(rows),
        "arrival_dates": dict(arrival_dates),
        "api_updated_date": first_response.get("updated_date"),
        "problems": problems,
        "commodities": summaries,
    }
    # Written last: a run folder without manifest.json is a run that didn't finish.
    (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    print(f"{status}: {len(rows)} rows for {feed_date} -> {run_dir.relative_to(config.REPO_ROOT)}")
    for p in problems:
        print(f"  problem: {p}")
    return 0 if status == "complete" else 1


if __name__ == "__main__":
    sys.exit(main())
