"""Tests for building staging from raw (real PostgreSQL, see conftest)."""

from __future__ import annotations

import datetime as dt

from conftest import fixture_records

from pipeline.load.postgres import load_run
from pipeline.transform.staging import build_changed_dates, build_date

DAY = dt.date(2026, 12, 21)


def rows(**changes) -> list[dict]:
    """The 3 real Tomato records, with fields changed in every one of them."""
    return [{**r, **changes} for r in fixture_records()]


def staged(db) -> list[tuple]:
    return db.execute(
        "select run_id, market, modal_price from staging.prices order by market"
    ).fetchall()


def test_uses_the_newest_complete_run(db, make_run):
    load_run(db, make_run("R1", rows(modal_price=1000, max_price=5000)))
    load_run(db, make_run("R2", rows(modal_price=2000, max_price=5000)))
    build_date(db, "daily_api", DAY)
    assert {(run, price) for run, _, price in staged(db)} == {("R2", 2000)}


def test_ignores_a_newer_run_that_is_incomplete(db, make_run):
    load_run(db, make_run("R1", rows(modal_price=1000, max_price=5000)))
    load_run(db, make_run("R2", rows(modal_price=2000, max_price=5000), status="incomplete"))
    build_date(db, "daily_api", DAY)
    assert {(run, price) for run, _, price in staged(db)} == {("R1", 1000)}


def test_rebuilding_a_date_does_not_duplicate(db, make_run):
    load_run(db, make_run("R1"))
    build_date(db, "daily_api", DAY)
    build_date(db, "daily_api", DAY)
    assert len(staged(db)) == 3
    assert db.execute("select count(*) from staging.builds").fetchone()[0] == 1


def test_only_dates_with_a_newer_run_are_rebuilt(db, make_run):
    load_run(db, make_run("R1"))
    assert list(build_changed_dates(db, "daily_api")) == [DAY]
    assert build_changed_dates(db, "daily_api") == {}  # nothing new
    load_run(db, make_run("R2"))
    assert build_changed_dates(db, "daily_api")[DAY]["run_id"] == "R2"


def test_every_input_row_is_accounted_for(db, make_run):
    a, b, c = fixture_records()
    records = [
        a,  # clean
        dict(a),  # a copy of the first row -> duplicate
        {**b, "modal_price": "NA"},  # -> rejected
        {**c, "commodity": "Onion Green"},  # -> out of scope
    ]
    load_run(db, make_run("R1", records))
    counts = build_date(db, "daily_api", DAY)
    buckets = [counts[k] for k in ("out_of_scope", "duplicates", "rejected", "clean")]
    assert buckets == [1, 1, 1, 1]

    build = db.execute(
        "select input, out_of_scope + duplicates + rejected + clean from staging.builds"
    ).fetchone()
    assert build == (4, 4)
    reason, market = db.execute(
        "select reject_reason, row_values->>'market' from staging.rejected_rows"
    ).fetchone()
    assert reason == "price is not a number"
    assert market == b["market"]


def test_date_without_a_complete_run_builds_nothing(db, make_run):
    load_run(db, make_run("R1", status="failed"))
    assert build_date(db, "daily_api", DAY) is None
    assert staged(db) == []
