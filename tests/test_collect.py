"""Tests for the daily collector, with a fake client (no network)."""

from __future__ import annotations

import json

from conftest import fixture_records

from pipeline import config
from pipeline.extract.collect import collect_daily
from pipeline.extract.datagov_client import ApiError, FetchResult


class FakeClient:
    """Returns the real 3-row Tomato page for every commodity, or raises for some."""

    def __init__(self, records=None, fail_for=()):
        self.records = fixture_records() if records is None else records
        self.fail_for = set(fail_for)

    def fetch_all(self, resource_id, filters, split_field=None, split_values=()):
        if filters["commodity"] in self.fail_for:
            raise ApiError("HTTP 503")
        body = {"status": "ok", "total": len(self.records), "records": self.records}
        return FetchResult(
            total=len(self.records),
            responses=[{"params": filters, "response": body}],
            requests_made=1,
        )


def test_saves_every_commodity_and_a_manifest(tmp_path):
    run_dir, manifest = collect_daily(FakeClient(), tmp_path)
    assert run_dir.parent.name == "date=2026-12-21"  # from the data, not today's date
    saved = sorted(p.name for p in run_dir.iterdir())
    assert saved == sorted(
        [f"{c.replace(' ', '_')}.json" for c in config.COMMODITIES] + ["manifest.json"]
    )
    on_disk = json.loads((run_dir / "manifest.json").read_text())
    assert on_disk == manifest
    assert manifest["status"] == "complete"
    assert manifest["rows_saved"] == 3 * len(config.COMMODITIES)


def test_a_failed_commodity_makes_the_run_incomplete(tmp_path):
    _, manifest = collect_daily(FakeClient(fail_for={"Garlic"}), tmp_path)
    assert manifest["status"] == "incomplete"
    assert any("Garlic" in p for p in manifest["problems"])


def test_more_than_one_date_in_the_feed_is_a_problem(tmp_path):
    first, *rest = fixture_records()
    records = [{**first, "arrival_date": "20/12/2026"}, *rest]
    _, manifest = collect_daily(FakeClient(records), tmp_path)
    assert manifest["status"] == "incomplete"
    assert "more than one arrival_date" in manifest["problems"][-1]


def test_nothing_fetched_is_a_failed_run(tmp_path):
    _, manifest = collect_daily(FakeClient(fail_for=set(config.COMMODITIES)), tmp_path)
    assert (manifest["status"], manifest["rows_saved"]) == ("failed", 0)
