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
    "bad_prices, check",
    [
        ("min_price = 500, modal_price = 400, max_price = 600", "min_le_modal_le_max"),
        ("min_price = 0, modal_price = 0, max_price = 0", "prices_positive"),
    ],
)
def test_critical_checks_catch_a_bad_row_that_got_past_cleaning(db, make_run, bad_prices, check):
    # Cleaning rejects such rows, so plant one in staging directly, as a cleaning bug would.
    staged(db, make_run)
    db.execute(
        f"update staging.prices set {bad_prices}"
        " where ctid = (select min(ctid) from staging.prices)"
    )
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


def test_one_bad_row_is_quarantined_and_the_day_still_loads(db, make_run, tmp_path):
    good = fixture_records()[0]
    rows = [{**good, "market": f"Market {i}"} for i in range(25)]  # 25 good rows
    rows.append({**good, "market": "Odd", "min_price": 500, "modal_price": 400, "max_price": 600})
    make_run("R1", rows)
    with logged_run(db, "test") as stats:
        run_pipeline(db, stats, tmp_path)
    # 1 of 26 rows (3.8%) is under the 5% limit: the bad row is rejected, the rest load.
    assert "blocked_dates" not in stats.details
    assert db.execute("select count(*) from core.fact_daily_price").fetchone()[0] == 25
    reason = db.execute("select reject_reason from staging.rejected_rows").fetchone()[0]
    assert reason == "min/modal/max out of order"


def test_a_mostly_bad_day_is_blocked(db, make_run, tmp_path):
    a, b, c = fixture_records()
    bad = {"min_price": 500, "modal_price": 400, "max_price": 600}
    make_run("R1", [a, {**b, **bad}, {**c, **bad}])
    with logged_run(db, "test") as stats:
        run_pipeline(db, stats, tmp_path)
    assert db.execute("select count(*) from core.fact_daily_price").fetchone()[0] == 0
    assert "rejected_share_below_limit" in stats.details["blocked_dates"][0]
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
