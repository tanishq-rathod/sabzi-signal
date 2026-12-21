"""Tests for reconciliation: tamper with one layer and check the right check notices."""

from __future__ import annotations

import pytest

from pipeline.ops.run_log import logged_run
from pipeline.process import run_pipeline
from pipeline.quality.reconcile import reconcile


@pytest.fixture
def loaded(db, make_run, tmp_path):
    """One real 3-row day pushed through the whole pipeline."""
    make_run("R1")
    with logged_run(db, "test") as stats:
        run_pipeline(db, stats, tmp_path)
    return db


def failed_checks(summary) -> set[str]:
    return {name for name, s in summary.items() if s["dates_failed"]}


def test_a_clean_run_reconciles(loaded):
    summary = reconcile(loaded, "check")
    assert failed_checks(summary) == set()
    assert all(s["dates_checked"] == 1 for s in summary.values())
    assert loaded.execute("select status from ops.pipeline_runs").fetchone()[0] == "success"


def test_a_row_missing_from_core_is_caught(loaded):
    loaded.execute(
        "delete from core.fact_daily_price"
        " where ctid = (select min(ctid) from core.fact_daily_price)"
    )
    assert failed_checks(reconcile(loaded, "check")) == {
        "staging_vs_core_rows",
        "staging_vs_core_modal_sum",
    }


def test_a_changed_price_in_core_is_caught(loaded):
    loaded.execute(
        "update core.fact_daily_price set modal_price = modal_price + 1"
        " where ctid = (select min(ctid) from core.fact_daily_price)"
    )
    assert failed_checks(reconcile(loaded, "check")) == {"staging_vs_core_modal_sum"}


def test_a_raw_record_lost_is_caught_and_stored(loaded):
    loaded.execute("delete from raw.api_records where id = (select min(id) from raw.api_records)")
    assert failed_checks(reconcile(loaded, "check")) == {"manifest_vs_raw", "raw_vs_staging"}
    a, b, diff = loaded.execute(
        """select value_a, value_b, diff from ops.recon_results
           where run_id = 'check' and check_name = 'manifest_vs_raw' and arrival_date is not null"""
    ).fetchone()
    assert (a, b, diff) == (3, 2, 1)


def test_the_run_fails_when_rows_do_not_reconcile(db, make_run, tmp_path):
    make_run("R1")
    with logged_run(db, "first") as stats:
        run_pipeline(db, stats, tmp_path)
    db.execute("delete from raw.api_records where id = (select min(id) from raw.api_records)")
    with logged_run(db, "second", "second") as stats:
        run_pipeline(db, stats, tmp_path)
    assert stats.details["recon_failures"]
    (status,) = db.execute(
        "select status from ops.pipeline_runs where run_id = 'second'"
    ).fetchone()
    assert status == "failed"
