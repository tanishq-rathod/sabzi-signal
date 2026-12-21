"""Tests for quality checks, the run log and one pipeline pass (real PostgreSQL)."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest
from conftest import fixture_records

from pipeline.load.postgres import load_run
from pipeline.ops.run_log import logged_run
from pipeline.process import run_pipeline
from pipeline.quality.checks import run_checks
from pipeline.transform.staging import build_date

DAY = dt.date(2026, 12, 21)


def staged(db, make_run, records=None, day="2026-12-21"):
    load_run(db, make_run("R1", records, day=day))
    build_date(db, "daily_api", dt.date.fromisoformat(day))


def results_by_name(results):
    return {r.name: r for r in results}


def edit_first(**changes) -> list[dict]:
    """The 3 real records, with the first one changed."""
    first, *rest = fixture_records()
    return [{**first, **changes}, *rest]


def test_real_records_pass_every_check(db, make_run):
    staged(db, make_run)
    results = run_checks(db, "daily_api", DAY, "test")
    assert all(r.passed for r in results)
    assert db.execute("select count(*) from ops.dq_results").fetchone()[0] == len(results)


@pytest.mark.parametrize(
    "changes, check",
    [
        ({"min_price": 500, "modal_price": 400, "max_price": 600}, "min_le_modal_le_max"),
        ({"min_price": 0, "modal_price": 0, "max_price": 0}, "prices_positive"),
    ],
)
def test_critical_checks_catch_bad_rows(db, make_run, changes, check):
    staged(db, make_run, edit_first(**changes))
    result = results_by_name(run_checks(db, "daily_api", DAY, "test"))[check]
    assert (result.severity, result.passed, result.failed_rows) == ("critical", False, 1)


def test_future_date_is_critical(db, make_run):
    future = [{**r, "arrival_date": "01/01/2099"} for r in fixture_records()]
    staged(db, make_run, future, day="2099-01-01")
    results = results_by_name(run_checks(db, "daily_api", dt.date(2099, 1, 1), "test"))
    assert results["arrival_date_not_in_future"].passed is False


def test_implausible_price_is_flagged_once(db, make_run):
    # Rs 1 per quintal = Rs 0.01 per kg: a placeholder, not a real price.
    staged(db, make_run, edit_first(min_price=1, modal_price=1, max_price=1))
    for _ in range(2):  # running the checks again must not duplicate the flag
        check = results_by_name(run_checks(db, "daily_api", DAY, "test"))["modal_price_plausible"]
        assert (check.severity, check.passed) == ("warning", False)
    count, value = db.execute("select count(*), min(value) from ops.flagged_rows").fetchone()
    assert (count, value) == (1, Decimal("0.01"))


def test_row_count_compared_with_the_same_weekday(db, make_run):
    staged(db, make_run)  # 3 clean rows today
    for weeks_back in (1, 2):
        db.execute(
            """insert into staging.builds (source, arrival_date, run_id, input, out_of_scope,
                                           duplicates, rejected, clean)
               values ('daily_api', %s, 'old', 100, 0, 0, 0, 100)""",
            (DAY - dt.timedelta(weeks=weeks_back),),
        )
    result = results_by_name(run_checks(db, "daily_api", DAY, "test"))["row_count_vs_usual"]
    assert result.passed is False
    assert "vs usual 100 (-97%)" in result.details


def test_pipeline_blocks_a_date_with_a_critical_failure(db, make_run, tmp_path):
    make_run("R1", edit_first(min_price=500, modal_price=400, max_price=600))
    with logged_run(db, "test") as stats:
        run_pipeline(db, stats, tmp_path)
    assert db.execute("select count(*) from core.fact_daily_price").fetchone()[0] == 0
    assert "min_le_modal_le_max" in stats.details["blocked_dates"][0]
    status = db.execute("select status from ops.pipeline_runs").fetchone()[0]
    assert status == "failed"


def test_pipeline_loads_good_data_and_logs_success(db, make_run, tmp_path):
    make_run("R1")
    with logged_run(db, "test") as stats:
        run_pipeline(db, stats, tmp_path)
    row = db.execute("select status, rows_extracted, rows_loaded from ops.pipeline_runs").fetchone()
    assert row == ("success", 3, 3)

    with logged_run(db, "test", "second") as stats:  # nothing new the second time
        run_pipeline(db, stats, tmp_path)
    assert (stats.rows_extracted, stats.rows_loaded) == (0, 0)


def test_run_log_records_a_crash(db):
    with pytest.raises(RuntimeError), logged_run(db, "test") as stats:
        raise RuntimeError("boom")
    status, details = db.execute(
        "select status, details from ops.pipeline_runs where run_id = %s", (stats.run_id,)
    ).fetchone()
    assert status == "failed"
    assert details["error"] == "RuntimeError: boom"
