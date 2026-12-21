"""Backfill past days from the history API, one day at a time.

Safe to rerun: a day that already has a complete history run on disk is skipped,
so after a failure it carries on where it stopped.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from pipeline.extract.collect import HISTORY, collect_history_day
from pipeline.extract.datagov_client import DataGovClient

YEARS_OF_HISTORY = 2


def default_range(today: dt.date) -> tuple[dt.date, dt.date]:
    """The last 2 years, ending 2 days ago (the history API fills in about a day late)."""
    end = today - dt.timedelta(days=2)
    return end - dt.timedelta(days=365 * YEARS_OF_HISTORY - 1), end


def chunks(start: dt.date, end: dt.date, size_days: int = 31) -> list[tuple[dt.date, dt.date]]:
    """Split a date range into pieces, so progress is saved piece by piece."""
    pieces = []
    while start <= end:
        piece_end = min(start + dt.timedelta(days=size_days - 1), end)
        pieces.append((start, piece_end))
        start = piece_end + dt.timedelta(days=1)
    return pieces


def complete_days(raw_dir: Path) -> set[dt.date]:
    """Days that already have a complete history run saved."""
    done = set()
    for manifest in raw_dir.glob(f"{HISTORY.folder}/date=*/run=*/manifest.json"):
        if json.loads(manifest.read_text(encoding="utf-8"))["status"] == "complete":
            done.add(dt.date.fromisoformat(manifest.parent.parent.name.removeprefix("date=")))
    return done


def backfill_days(
    client: DataGovClient, raw_dir: Path, start: dt.date, end: dt.date
) -> dict[str, list[str]]:
    """Fetch every day from start to end that isn't done yet. Returns what happened."""
    done = complete_days(raw_dir)
    report: dict[str, list[str]] = {"fetched": [], "skipped": [], "problems": []}
    day = start
    while day <= end:
        if day in done:
            report["skipped"].append(day.isoformat())
        else:
            _, manifest = collect_history_day(client, raw_dir, day)
            report["fetched"].append(day.isoformat())
            if manifest["status"] != "complete":
                report["problems"].append(f"{day}: {manifest['status']} {manifest['problems'][:2]}")
        day += dt.timedelta(days=1)
    return report
