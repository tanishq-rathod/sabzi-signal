"""Collect API data for our commodities and save the raw responses.

Each run gets its own folder and never overwrites an earlier one:

    data/raw/source=daily/date=YYYY-MM-DD/run=YYYYMMDDTHHMMSSZ/      (daily feed)
    data/raw/source=history/date=YYYY-MM-DD/run=YYYYMMDDTHHMMSSZ/    (history, one day)
        Tomato.json, Green_Chilli.json, ...   API responses for that commodity, unchanged
        manifest.json                         written last: requests, row counts, problems

The date in the path is the arrival_date in the data, not the day it ran,
because the daily feed can still show yesterday's date after midnight.
"""

from __future__ import annotations

import datetime as dt
import json
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pipeline import config
from pipeline.extract.datagov_client import ApiError, DataGovClient


@dataclass(frozen=True)
class Source:
    """How one API names things. The two APIs differ (see docs/stage0_data_check.md)."""

    name: str  # 'daily_api' / 'history_api' (stored with every row)
    folder: str  # folder under data/raw
    resource_id: str
    commodity_field: str  # used both as the filter name and the record field
    state_filter: str  # exact-match filter used to split big requests
    date_field: str  # record field holding dd/mm/yyyy


DAILY = Source(
    "daily_api",
    "source=daily",
    config.DAILY_RESOURCE_ID,
    "commodity",
    "state.keyword",
    "arrival_date",
)
HISTORY = Source(
    "history_api",
    "source=history",
    config.HISTORY_RESOURCE_ID,
    "Commodity",
    "State",
    "Arrival_Date",
)


def partition_date(arrival_dates: Counter) -> dt.date:
    """The most common arrival_date in the data; today's date if there's nothing usable."""
    for value, _count in arrival_dates.most_common():
        try:
            return datetime.strptime(str(value), "%d/%m/%Y").date()
        except ValueError:
            continue
    return dt.date.today()


def collect(
    client: DataGovClient, raw_dir: Path, source: Source, extra_filters: dict | None = None
) -> tuple[Path, dict]:
    """Fetch every configured commodity, save the responses, return (run folder, manifest)."""
    started = datetime.now(UTC)
    run_id = started.strftime("%Y%m%dT%H%M%SZ")

    results: dict[str, list[dict]] = {}
    summaries: dict[str, dict] = {}
    for commodity in config.COMMODITIES:
        filters = {source.commodity_field: commodity, **(extra_filters or {})}
        try:
            # Paging loses rows on this API, so big requests are split by state instead.
            result = client.fetch_all(
                source.resource_id, filters, source.state_filter, config.known_state_names()
            )
        except ApiError as exc:
            results[commodity] = []
            summaries[commodity] = {"rows_saved": 0, "problems": [f"{commodity}: {exc}"]}
            continue
        results[commodity] = result.responses
        summaries[commodity] = {
            "filter_total": result.total,
            "split_by_state": result.requests_made > 1,
            "requests": result.requests_made,
            "rows_saved": len(result.records),
            # The daily API's filter matches words, so not every row is this commodity.
            "rows_with_exact_name": sum(
                r.get(source.commodity_field) == commodity for r in result.records
            ),
            "problems": [f"{commodity} / {p}" for p in result.problems],
        }

    rows = [r for saved in results.values() for item in saved for r in item["response"]["records"]]
    arrival_dates = Counter(r.get(source.date_field) for r in rows)
    problems = [p for s in summaries.values() for p in s["problems"]]
    if len(arrival_dates) > 1:
        problems.append(f"more than one arrival_date in the feed: {dict(arrival_dates)}")
    status = "complete" if not problems else ("incomplete" if rows else "failed")

    feed_date = partition_date(arrival_dates)
    run_dir = raw_dir / source.folder / f"date={feed_date.isoformat()}" / f"run={run_id}"
    run_dir.mkdir(parents=True)
    for commodity, saved in results.items():
        path = run_dir / f"{commodity.replace(' ', '_')}.json"
        path.write_text(json.dumps(saved, ensure_ascii=False), encoding="utf-8")

    first_response = next((i["response"] for saved in results.values() for i in saved), {})
    manifest = {
        "run_id": run_id,
        "source": source.name,
        "resource_id": source.resource_id,
        "filters": extra_filters or {},
        "started_at": started.isoformat(timespec="seconds"),
        "finished_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "status": status,
        "rows_saved": len(rows),
        "arrival_dates": dict(arrival_dates),
        "api_updated_date": first_response.get("updated_date"),
        "problems": problems,
        "commodities": summaries,
    }
    # Written last: a run folder without manifest.json is a run that didn't finish.
    (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return run_dir, manifest


def collect_daily(client: DataGovClient, raw_dir: Path) -> tuple[Path, dict]:
    """Today's daily feed."""
    return collect(client, raw_dir, DAILY)


def collect_history_day(client: DataGovClient, raw_dir: Path, day: dt.date) -> tuple[Path, dict]:
    """One past day from the history API."""
    return collect(client, raw_dir, HISTORY, {"Arrival_Date": day.strftime("%d-%m-%Y")})
