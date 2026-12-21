"""Tests for loading staging into the core star schema (real PostgreSQL, see conftest)."""

from __future__ import annotations

import datetime as dt

from conftest import fixture_records

from pipeline.load.core import load_core_date
from pipeline.load.postgres import load_run
from pipeline.transform.staging import build_date

DAY = dt.date(2026, 12, 21)  # a Monday


def stage(db, make_run, run_id="R1", records=None):
    load_run(db, make_run(run_id, records))
    build_date(db, "daily_api", DAY)


def count(db, table: str) -> int:
    return db.execute(f"select count(*) from {table}").fetchone()[0]


def test_facts_match_staging(db, make_run):
    stage(db, make_run)
    assert load_core_date(db, "daily_api", DAY) == count(db, "staging.prices") == 3
    staged = db.execute("select market, modal_price from staging.prices order by market").fetchall()
    loaded = db.execute(
        """
        select m.market, f.modal_price
        from core.fact_daily_price f join core.dim_market m using (market_id)
        order by m.market
        """
    ).fetchall()
    assert loaded == staged


def test_reloading_a_date_does_not_duplicate(db, make_run):
    stage(db, make_run)
    load_core_date(db, "daily_api", DAY)
    load_core_date(db, "daily_api", DAY)
    assert count(db, "core.fact_daily_price") == 3
    assert count(db, "core.dim_date") == 1
    assert count(db, "core.dim_commodity") == 1


def test_reload_replaces_facts_after_a_newer_run(db, make_run):
    stage(db, make_run, "R1")
    load_core_date(db, "daily_api", DAY)
    stage(db, make_run, "R2", fixture_records()[:1])  # the newer run has only 1 row
    assert load_core_date(db, "daily_api", DAY) == 1
    assert db.execute("select distinct run_id from core.fact_daily_price").fetchall() == [("R2",)]
    assert count(db, "core.dim_market") == 3  # dimensions keep markets seen before


def test_date_dimension_attributes(db, make_run):
    stage(db, make_run)
    load_core_date(db, "daily_api", DAY)
    row = db.execute(
        "select date_id, year, month, week_start, day_of_week from core.dim_date"
    ).fetchone()
    assert row == (20261221, 2026, 12, DAY, 1)
