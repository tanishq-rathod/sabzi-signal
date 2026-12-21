"""Stage 0 data check: look at both data.gov.in APIs before building anything.

Prints the real field names, sample rows and filter behaviour of both APIs, scans one
full day of the daily feed, and finds the history API's date range and yearly coverage.
Everything printed is also saved to data/stage0/report_<date>.txt.

Run from the repo root:  .venv\\Scripts\\python.exe scripts\\check_apis.py
"""

from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

BASE_URL = "https://api.data.gov.in/resource/"
DAILY_ID = "9ef84268-d588-465a-a308-a864a43d0070"
HISTORY_ID = "35985678-0d79-46b4-9ed6-6f13308a1d24"
COMMODITIES = ["Tomato", "Onion", "Potato", "Green Chilli", "Garlic"]

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "data" / "stage0"
TIMEOUT_SECONDS = 30
# Requests with the default "python-requests/x.y" User-Agent got no response in testing
# (see docs/incidents/), so we send our own.
HEADERS = {"User-Agent": "sabzi-signal/0.1 (portfolio data project)"}
PAUSE_SECONDS = 0.5  # politeness gap between calls
MAX_ATTEMPTS = 5
RETRY_STATUSES = {429, 500, 502, 503, 504}
PAGE_SIZE = 1000

_report: list[str] = []


def say(text: str = "") -> None:
    """Print a line and keep it for the saved report."""
    print(text)
    _report.append(text)


def section(title: str) -> None:
    say()
    say("=" * 78)
    say(title)
    say("=" * 78)


def load_api_key() -> str:
    """Read DATA_GOV_API_KEY from the environment, else from .env at the repo root.

    A tiny parser instead of python-dotenv: one less dependency for one line of config.
    """
    key = os.environ.get("DATA_GOV_API_KEY", "")
    env_file = ROOT / ".env"
    if not key and env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            name, sep, value = line.partition("=")
            if sep and name.strip() == "DATA_GOV_API_KEY":
                key = value.strip().strip("'\"")
    if not key or key == "your_key_here":
        sys.exit("No API key. Copy .env.example to .env and set DATA_GOV_API_KEY.")
    return key


def call(resource_id: str, key: str, **params: str | int) -> dict:
    """GET one page of a resource, retrying network errors, 429 and 5xx with backoff.

    Other HTTP errors (e.g. 403 for a bad key) stop immediately: retrying won't fix them.
    """
    query = {"api-key": key, "format": "json", **params}
    error = ""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        wait = 2**attempt  # 2s, 4s, 8s, 16s
        try:
            resp = requests.get(
                BASE_URL + resource_id, params=query, headers=HEADERS, timeout=TIMEOUT_SECONDS
            )
        except requests.RequestException as exc:
            # Connection errors include the full URL, and the URL contains the key.
            error = f"{type(exc).__name__}: {exc}".replace(key, "***")
        else:
            if resp.status_code == 200:
                time.sleep(PAUSE_SECONDS)
                body = resp.json()
                # Errors from the search backend arrive as HTTP 200 with status "error".
                if body.get("status") != "ok":
                    sys.exit(f"API error inside a 200 response: {str(body.get('message'))[:300]}")
                return body
            if resp.status_code not in RETRY_STATUSES:
                sys.exit(f"HTTP {resp.status_code} from API (not retrying): {resp.text[:300]}")
            error = f"HTTP {resp.status_code}"
            # If the server says how long to back off, do what it asks.
            retry_after = resp.headers.get("Retry-After", "")
            if retry_after.isdigit():
                wait = max(wait, int(retry_after))
        if attempt < MAX_ATTEMPTS:
            say(f"  ! {error} - retry {attempt}/{MAX_ATTEMPTS - 1} in {wait}s")
            time.sleep(wait)
    sys.exit(f"Gave up after {MAX_ATTEMPTS} attempts: {error}")


def total_for(resource_id: str, key: str, **filters: str) -> int:
    """Number of records matching the filters (asks for 1 row, reads 'total')."""
    params = {f"filters[{name}]": value for name, value in filters.items()}
    return int(call(resource_id, key, limit=1, **params).get("total", 0))


def describe_metadata(body: dict) -> None:
    """Print the field list, the filterable fields and the record count."""
    say(f"title: {body.get('title')}")
    say(f"updated_date: {body.get('updated_date')}   total records: {body.get('total')}")
    say("fields (id -> published name, type):")
    for field in body.get("field", []):
        garbled = "   <-- encoded space in name" if "_x0020_" in field["name"] else ""
        say(f"  {field['id']:<16} -> {field['name']:<20} {field['type']}{garbled}")
    say("filterable fields (field_exposed):")
    for field in body.get("field_exposed", []):
        extras = {k: v for k, v in field.items() if k not in ("id", "name", "type")}
        say(f"  filters[{field['id']}]  {field['type']}  {extras or ''}")


def show_samples(records: list[dict], n: int = 3) -> None:
    say("sample records (raw, with Python types shown):")
    for record in records[:n]:
        say(f"  {record}")
    if records:
        types = {k: type(v).__name__ for k, v in records[0].items()}
        say(f"  value types: {types}")


def detect_page_cap(resource_id: str, key: str) -> int:
    """Return how many rows one call really gives (the public sample key is capped at 10)."""
    body = call(resource_id, key, limit=PAGE_SIZE)
    got, total = int(body.get("count", 0)), int(body.get("total", 0))
    say(f"asked for limit={PAGE_SIZE}: got {got} rows (total {total})")
    if got < min(PAGE_SIZE, total):
        say(f"  -> this key is capped at {got} rows per call (the public sample key does this).")
    return got


def fetch_all(resource_id: str, key: str, page_size: int, **filters: str) -> list[dict]:
    """Page through every record matching the filters."""
    params = {f"filters[{name}]": value for name, value in filters.items()}
    records: list[dict] = []
    offset, total = 0, None
    while total is None or offset < total:
        body = call(resource_id, key, limit=page_size, offset=offset, **params)
        total = int(body.get("total", 0))
        page = body.get("records", [])
        if not page:  # defensive: stop rather than loop forever if total is wrong
            say(f"  ! empty page at offset {offset} although total={total}")
            break
        records.extend(page)
        offset += len(page)
        print(f"  fetched {offset}/{total}", end="\r")
    print()
    return records


def profile_day(records: list[dict], prefix: str) -> None:
    """Facts about one day of records that later cleaning and quality checks depend on."""
    if prefix == "history":
        key_cols = ["Arrival_Date", "State", "District", "Market", "Commodity", "Variety", "Grade"]
    else:
        key_cols = ["arrival_date", "state", "district", "market", "commodity", "variety", "grade"]
    say(f"rows fetched: {len(records)}")
    say(f"arrival_date values: {dict(Counter(r.get(key_cols[0]) for r in records))}")
    states = sorted({str(r.get(key_cols[1])) for r in records})
    say(f"distinct states ({len(states)}): {states}")
    say(f"distinct markets: {len({(r.get(key_cols[2]), r.get(key_cols[3])) for r in records})}")

    commodity_col = key_cols[4]
    words = ["tomato", "onion", "potato", "chilli", "chili", "garlic"]
    names = Counter(r.get(commodity_col) for r in records)
    ours = {n: c for n, c in names.items() if any(w in str(n).lower() for w in words)}
    say(f"commodity names containing our keywords (name: rows): {ours}")
    say(f"distinct commodities overall: {len(names)}")

    fields = sorted({k for r in records for k in r})
    empties = {f: sum(1 for r in records if r.get(f) in (None, "", "NA")) for f in fields}
    say(f"empty/NA values per field: {({f: n for f, n in empties.items() if n}) or 'none'}")

    price = {"min": "min_price", "max": "max_price", "modal": "modal_price"}
    if prefix == "history":
        price = {"min": "Min_Price", "max": "Max_Price", "modal": "Modal_Price"}
    bad_order = bad_value = 0
    for r in records:
        try:
            lo, mo, hi = (float(r[price[k]]) for k in ("min", "modal", "max"))
        except (KeyError, TypeError, ValueError):
            bad_value += 1
            continue
        if not lo <= mo <= hi:
            bad_order += 1
    say(f"rows with unparseable prices: {bad_value}; rows where NOT min<=modal<=max: {bad_order}")

    # Two different problems look alike: identical copies (from unstable paging) and
    # the same natural key with different prices (a real data conflict).
    exact = Counter(json.dumps(r, sort_keys=True) for r in records)
    prices_by_key: dict[tuple, set] = {}
    for r in records:
        natural_key = tuple(r.get(c) for c in key_cols)
        prices_by_key.setdefault(natural_key, set()).add(tuple(r.get(price[k]) for k in price))
    conflicts = sum(1 for p in prices_by_key.values() if len(p) > 1)
    say(f"unique rows: {len(exact)} (exact copies: {len(records) - len(exact)})")
    say(f"natural keys with conflicting prices: {conflicts}")


def check_daily(key: str) -> tuple[str | None, int]:
    section("1. DAILY API: metadata and samples")
    body = call(DAILY_ID, key, limit=5)
    describe_metadata(body)
    show_samples(body.get("records", []))

    section("2. DAILY API: rows per call, and rows per commodity filter")
    cap = detect_page_cap(DAILY_ID, key)
    for name in COMMODITIES:
        say(f"  filters[commodity]={name!r:<16} total={total_for(DAILY_ID, key, commodity=name)}")
    say("  (the filter matches words, so these include e.g. Sweet Potato - compare section 3)")

    section("3. DAILY API: full scan of today's feed")
    feed_date = (body.get("records") or [{}])[0].get("arrival_date")
    if cap < PAGE_SIZE:
        say("skipped: needs a key that returns 1000 rows per call.")
        return feed_date, cap
    records = fetch_all(DAILY_ID, key, cap)
    profile_day(records, "daily")
    path = OUT_DIR / f"daily_{date.today().isoformat()}.json"
    path.write_text(json.dumps(records, ensure_ascii=False), encoding="utf-8")
    say(f"saved raw rows to {path.relative_to(ROOT)} (git-ignored)")
    return feed_date, cap


def to_date(text: str) -> date:
    return datetime.strptime(text, "%d/%m/%Y").date()


def yearly_coverage(key: str, first_year: int, latest: date) -> None:
    """Rows on one sample day per year, overall and per commodity: coverage, not totals.

    One date per year keeps this to 6 calls a year instead of thousands.
    """
    say(f"{'year':<6}{'date':<12}{'all':>8}" + "".join(f"{c:>14}" for c in COMMODITIES))
    for year in range(first_year, latest.year + 1):
        day = date(year, 6, 15)
        day += timedelta((2 - day.weekday()) % 7)  # next Wednesday: a normal trading day
        if day > latest:
            day = latest - timedelta(7)
        when = day.strftime("%d-%m-%Y")
        all_rows = total_for(HISTORY_ID, key, Arrival_Date=when)
        per = [total_for(HISTORY_ID, key, Arrival_Date=when, Commodity=c) for c in COMMODITIES]
        say(f"{year:<6}{day.isoformat():<12}{all_rows:>8}" + "".join(f"{n:>14}" for n in per))


def check_history(key: str, feed_date: str | None, cap: int) -> None:
    section("4. HISTORY API: metadata and samples")
    body = call(HISTORY_ID, key, limit=5)
    describe_metadata(body)
    show_samples(body.get("records", []))

    section("5. HISTORY API: date range (sort by Arrival_Date, then verify with a filter)")
    first = call(HISTORY_ID, key, limit=1, **{"sort[Arrival_Date]": "asc"})["records"][0]
    last = call(HISTORY_ID, key, limit=1, **{"sort[Arrival_Date]": "desc"})["records"][0]
    earliest, latest = to_date(first["Arrival_Date"]), to_date(last["Arrival_Date"])
    say(f"earliest Arrival_Date: {earliest}   latest Arrival_Date: {latest}")
    for label, day in (("earliest", earliest), ("day before earliest", earliest - timedelta(1))):
        n = total_for(HISTORY_ID, key, Arrival_Date=day.strftime("%d-%m-%Y"))
        say(f"  verify {label} {day}: {n} rows")

    say("date filter formats on the latest date (same total = the API accepts it):")
    for fmt in ("%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d"):
        n = total_for(HISTORY_ID, key, Arrival_Date=latest.strftime(fmt))
        say(f"  {latest.strftime(fmt):<12} -> {n}")

    say("rows per day for the last 10 days (shows how far the history API lags):")
    for back in range(10):
        day = latest - timedelta(back)
        n = total_for(HISTORY_ID, key, Arrival_Date=day.strftime("%d-%m-%Y"))
        say(f"  {day} {day.strftime('%a')}: {n}")

    section("6. HISTORY API: yearly coverage (rows on one mid-June Wednesday per year)")
    yearly_coverage(key, earliest.year, latest)

    section("7. HISTORY API: full scan of one recent weekday (names, prices, duplicates)")
    if cap < PAGE_SIZE:
        say("skipped: needs a key that returns 1000 rows per call.")
    else:
        day = latest - timedelta(1)
        while day.weekday() >= 5:  # weekends are thin; pick a weekday
            day -= timedelta(1)
        say(f"scanning {day}")
        records = fetch_all(HISTORY_ID, key, cap, Arrival_Date=day.strftime("%d-%m-%Y"))
        profile_day(records, "history")
        path = OUT_DIR / f"history_{day.isoformat()}.json"
        path.write_text(json.dumps(records, ensure_ascii=False), encoding="utf-8")
        say(f"saved raw rows to {path.relative_to(ROOT)} (git-ignored)")

    section("8. SAME DATE IN BOTH APIs")
    if feed_date:
        day = to_date(feed_date)
        daily_n = total_for(DAILY_ID, key)
        history_n = total_for(HISTORY_ID, key, Arrival_Date=day.strftime("%d-%m-%Y"))
        say(f"{day}: daily API {daily_n} rows, history API {history_n} rows")
        say("(if history is far lower, it hasn't filled this date in yet - compare section 5)")


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # market names can be non-ASCII
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    key = load_api_key()
    started = time.time()
    say(f"Stage 0 API check - run at {datetime.now():%Y-%m-%d %H:%M}")
    try:
        feed_date, cap = check_daily(key)
        check_history(key, feed_date, cap)
        section(f"done in {time.time() - started:.0f}s")
    finally:  # save what we learned even if the run stops part-way
        report = OUT_DIR / f"report_{date.today().isoformat()}.txt"
        report.write_text("\n".join(_report), encoding="utf-8")
        print(f"report saved to {report.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
