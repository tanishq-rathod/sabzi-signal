"""Tests for the history backfill, with a fake client (no network)."""

from __future__ import annotations

import datetime as dt

from pipeline.backfill import backfill_days, chunks, complete_days, default_range
from pipeline.extract.datagov_client import ApiError, FetchResult


class FakeHistoryClient:
    """One Tomato row per commodity for whichever day is asked; can fail on chosen days."""

    def __init__(self, fail_days=()):
        self.fail_days = set(fail_days)
        self.days_asked: list[str] = []

    def fetch_all(self, resource_id, filters, split_field=None, split_values=()):
        day = filters["Arrival_Date"]  # dd-mm-yyyy
        self.days_asked.append(day)
        if day in self.fail_days:
            raise ApiError("HTTP 503")
        record = {
            "Arrival_Date": day.replace("-", "/"),
            "Commodity": filters["Commodity"],
            "State": "Kerala",
            "District": "Ernakulam",
            "Market": "Aluva",
            "Variety": "Local",
            "Grade": "FAQ",
            "Min_Price": "2000",
            "Max_Price": "2400",
            "Modal_Price": "2200",
        }
        body = {"status": "ok", "total": 1, "records": [record]}
        return FetchResult(
            total=1, responses=[{"params": filters, "response": body}], requests_made=1
        )


def test_default_range_is_two_years_ending_two_days_ago():
    start, end = default_range(dt.date(2026, 12, 22))
    assert end == dt.date(2026, 12, 20)
    assert (end - start).days + 1 == 730


def test_chunks_cover_the_range_without_gaps():
    pieces = chunks(dt.date(2026, 1, 1), dt.date(2026, 3, 10), size_days=31)
    assert pieces[0] == (dt.date(2026, 1, 1), dt.date(2026, 1, 31))
    assert pieces[-1][1] == dt.date(2026, 3, 10)
    for (_, a_end), (b_start, _) in zip(pieces, pieces[1:], strict=False):
        assert b_start == a_end + dt.timedelta(days=1)


def test_backfill_saves_each_day_and_resumes(tmp_path):
    start, end = dt.date(2026, 12, 1), dt.date(2026, 12, 3)
    first = backfill_days(FakeHistoryClient(fail_days={"02-12-2026"}), tmp_path, start, end)
    assert first["fetched"] == ["2026-12-01", "2026-12-02", "2026-12-03"]
    assert len(first["problems"]) == 1  # 2 Dec failed
    assert complete_days(tmp_path) == {dt.date(2026, 12, 1), dt.date(2026, 12, 3)}

    client = FakeHistoryClient()
    second = backfill_days(client, tmp_path, start, end)  # rerun: only the failed day
    assert second["fetched"] == ["2026-12-02"]
    assert second["skipped"] == ["2026-12-01", "2026-12-03"]
    assert set(client.days_asked) == {"02-12-2026"}
    assert (tmp_path / "source=history" / "date=2026-12-02").exists()
