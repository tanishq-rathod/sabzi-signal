"""Collect today's daily-feed prices for our commodities and save the raw API responses.

Needs no database or Airflow, so daily data could start piling up from day one.
Each run gets its own folder and never overwrites an earlier one:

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
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path

from pipeline import config
from pipeline.extract.datagov_client import ApiError, DataGovClient


def partition_date(arrival_dates: Counter) -> date:
    """The most common arrival_date in the data; today's date if there's nothing usable."""
    for value, _count in arrival_dates.most_common():
        try:
            return datetime.strptime(str(value), "%d/%m/%Y").date()
        except ValueError:
            continue
    return date.today()


def collect_daily(client: DataGovClient, raw_dir: Path) -> tuple[Path, dict]:
    """Fetch every configured commodity, save the responses, return (run folder, manifest)."""
    started = datetime.now(UTC)
    run_id = started.strftime("%Y%m%dT%H%M%SZ")
    print(f"run {run_id}")

    results: dict[str, list[dict]] = {}
    summaries: dict[str, dict] = {}
    for commodity in config.COMMODITIES:
        print(f"  {commodity}")
        try:
            # The commodity filter matches words, and paging loses rows, so the client
            # splits big commodities by state (exact-match field) instead of paging.
            result = client.fetch_all(
                config.DAILY_RESOURCE_ID, {"commodity": commodity}, "state.keyword", config.STATES
            )
        except ApiError as exc:
            results[commodity] = []
            summaries[commodity] = {"rows_saved": 0, "problems": [f"{commodity}: {exc}"]}
            print(f"    failed: {exc}")
            continue
        results[commodity] = result.responses
        summaries[commodity] = {
            "filter_total": result.total,
            "split_by_state": result.requests_made > 1,
            "requests": result.requests_made,
            "rows_saved": len(result.records),
            "rows_with_exact_name": sum(r.get("commodity") == commodity for r in result.records),
            "problems": [f"{commodity} / {p}" for p in result.problems],
        }
        split = " (split by state)" if result.requests_made > 1 else ""
        print(f"    {len(result.records)} rows saved{split}")

    rows = [r for saved in results.values() for item in saved for r in item["response"]["records"]]
    arrival_dates = Counter(r.get("arrival_date") for r in rows)
    problems = [p for s in summaries.values() for p in s["problems"]]
    if len(arrival_dates) > 1:
        problems.append(f"more than one arrival_date in the feed: {dict(arrival_dates)}")
    status = "complete" if not problems else ("incomplete" if rows else "failed")

    feed_date = partition_date(arrival_dates)
    run_dir = raw_dir / "source=daily" / f"date={feed_date.isoformat()}" / f"run={run_id}"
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


def main() -> int:
    client = DataGovClient(config.api_key())
    run_dir, manifest = collect_daily(client, config.RAW_DIR)
    where = run_dir.relative_to(config.REPO_ROOT)
    print(f"{manifest['status']}: {manifest['rows_saved']} rows -> {where}")
    for p in manifest["problems"]:
        print(f"  problem: {p}")
    return 0 if manifest["status"] == "complete" else 1


if __name__ == "__main__":
    sys.exit(main())
