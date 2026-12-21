"""Tests for the marts, on small hand-made core data (real PostgreSQL)."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

from pipeline.marts import build_marts

MONDAY = dt.date(2026, 11, 2)


def add_price(db, day, market, rs_per_kg, commodity="Tomato", source="history_api", state="Kerala"):
    """Insert one fact (and its dimension rows), as the core load would."""
    day_id = int(day.strftime("%Y%m%d"))
    db.execute(
        """
        insert into core.dim_date (date_id, date, year, month, iso_week, week_start, day_of_week)
        values (%s, %s, %s, %s, 1, date_trunc('week', %s::date)::date, 1)
        on conflict do nothing
        """,
        (day_id, day, day.year, day.month, day),
    )
    db.execute(
        "insert into core.dim_market (state, district, market) values (%s, 'D', %s)"
        " on conflict do nothing",
        (state, market),
    )
    db.execute(
        "insert into core.dim_commodity (commodity) values (%s) on conflict do nothing",
        (commodity,),
    )
    db.execute(
        """
        insert into core.fact_daily_price
            (date_id, market_id, commodity_id, variety, grade, source,
             min_price, max_price, modal_price, modal_price_per_kg, run_id)
        select %s, m.market_id, c.commodity_id, 'Local', 'FAQ', %s, %s, %s, %s, %s, 'r'
        from core.dim_market m, core.dim_commodity c
        where m.state = %s and m.market = %s and c.commodity = %s
        """,
        (
            day_id,
            source,
            rs_per_kg * 100,
            rs_per_kg * 100,
            rs_per_kg * 100,
            rs_per_kg,
            state,
            market,
            commodity,
        ),
    )


def weekly(db, state="All India"):
    return db.execute(
        "select week_start, median_rs_per_kg from marts.weekly_commodity_price"
        " where state = %s order by week_start",
        (state,),
    ).fetchall()


def test_weekly_median_per_state_and_all_india(db):
    add_price(db, MONDAY, "A", 10, state="Kerala")
    add_price(db, MONDAY, "B", 30, state="Kerala")
    add_price(db, MONDAY + dt.timedelta(days=2), "C", 50, state="Goa")
    build_marts(db)
    assert weekly(db, "Kerala") == [(MONDAY, Decimal("20.00"))]
    assert weekly(db, "All India") == [(MONDAY, Decimal("30.00"))]


def test_history_is_preferred_over_the_daily_feed_for_the_same_date(db):
    add_price(db, MONDAY, "A", 10, source="history_api")
    add_price(db, MONDAY, "A", 99, source="daily_api")  # same date: ignored
    add_price(db, MONDAY + dt.timedelta(days=1), "A", 30, source="daily_api")  # no history yet
    build_marts(db)
    sources = db.execute("select date, source from marts.v_prices order by date").fetchall()
    assert sources == [(MONDAY, "history_api"), (MONDAY + dt.timedelta(days=1), "daily_api")]


def test_flagged_rows_are_left_out(db):
    add_price(db, MONDAY, "A", 20)
    add_price(db, MONDAY, "B", 0.01)  # a placeholder price, flagged by the quality check
    db.execute(
        """insert into ops.flagged_rows values
           ('history_api', %s, 'Kerala', 'D', 'B', 'Tomato', 'Local', 'FAQ',
            'modal_price_plausible', 0.01)""",
        (MONDAY,),
    )
    build_marts(db)
    assert weekly(db) == [(MONDAY, Decimal("20.00"))]


def test_spike_is_a_week_well_above_the_previous_eight(db):
    for week in range(9):  # 8 calm weeks at Rs 20, then Rs 40
        add_price(db, MONDAY + dt.timedelta(weeks=week), "A", 40 if week == 8 else 20)
    build_marts(db)
    rows = db.execute(
        """select week_start, baseline_rs_per_kg, pct_above_baseline, is_spike
           from marts.price_spikes"""
    ).fetchall()
    # Only the 9th week has 8 weeks before it.
    assert rows == [(MONDAY + dt.timedelta(weeks=8), Decimal("20.00"), Decimal("100.0"), True)]


def test_spread_across_markets_on_one_day(db):
    for i, price in enumerate(range(10, 101, 10)):  # 10 markets: Rs 10, 20, ... 100
        add_price(db, MONDAY, f"M{i}", price)
    add_price(db, MONDAY + dt.timedelta(days=1), "M0", 10)  # only 1 market: left out
    build_marts(db)
    rows = db.execute(
        "select date, markets, min_rs_per_kg, max_rs_per_kg, p90_p10_ratio from marts.market_spread"
    ).fetchall()
    # percentile_cont interpolates: p10 = 10 + 0.9 * 10 = 19, p90 = 90 + 0.1 * 10 = 91.
    assert rows == [(MONDAY, 10, Decimal("10.00"), Decimal("100.00"), Decimal("4.79"))]  # 91/19


def test_rebuilding_gives_the_same_result(db):
    add_price(db, MONDAY, "A", 20)
    first = build_marts(db)
    assert build_marts(db) == first
    assert weekly(db) == [(MONDAY, Decimal("20.00"))]
