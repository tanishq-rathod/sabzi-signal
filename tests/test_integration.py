"""End to end: one day with every kind of problem seen so far, through the whole pipeline.

raw -> staging -> quality checks -> core -> marts -> reconciliation, on a real
PostgreSQL. This is the test CI runs against a Postgres service container.
"""

from __future__ import annotations

from conftest import fixture_records

from pipeline.ops.run_log import logged_run
from pipeline.process import run_pipeline


def messy_day() -> list[dict]:
    a, b, c = fixture_records()  # 3 real Tomato rows from different markets
    # A normal day has thousands of good rows; 60 more keep the bad ones under the
    # 5% rejected-rows limit, as on a real day.
    normal = [{**a, "market": f"Market {i}"} for i in range(60)]
    return normal + [
        a,
        b,
        c,
        dict(a),  # sent twice by the API -> duplicate
        {**a, "commodity": "Onion"},  # a second commodity, clean
        {**a, "commodity": "Sweet Potato"},  # matched by the API's word filter -> out of scope
        {**a, "commodity": "Potato", "modal_price": "NA"},  # -> rejected: price not a number
        {**b, "commodity": "Garlic", "modal_price": 9000, "max_price": 9500},  # conflicting pair
        {**b, "commodity": "Garlic", "modal_price": 9100, "max_price": 9500},  # -> both rejected
        # A placeholder price (Rs 0.01/quintal): passes the critical checks, gets flagged.
        {**c, "commodity": "Onion", "min_price": 1, "modal_price": 1, "max_price": 1},
    ]


def one(db, sql: str):
    return db.execute(sql).fetchone()


def test_one_messy_day_end_to_end(db, make_run, tmp_path):
    make_run("R1", messy_day())
    with logged_run(db, "integration") as stats:
        run_pipeline(db, stats, tmp_path)

    # raw: exactly what was "collected"
    assert one(db, "select count(*) from raw.api_records") == (70,)

    # staging: every row in exactly one bucket
    assert one(
        db, "select input, out_of_scope, duplicates, rejected, clean from staging.builds"
    ) == (70, 1, 1, 3, 65)
    reasons = db.execute(
        "select reject_reason, count(*) from staging.rejected_rows group by 1 order by 1"
    ).fetchall()
    assert reasons == [("different prices for the same key", 2), ("price is not a number", 1)]

    # quality checks: no critical failure; the placeholder price is flagged, not dropped
    assert one(
        db, "select count(*) from ops.dq_results where severity = 'critical' and status = 'fail'"
    ) == (0,)
    assert one(db, "select commodity from ops.flagged_rows") == ("Onion",)

    # core keeps all clean rows (flagged ones too); the marts leave the flagged row out
    assert one(db, "select count(*) from core.fact_daily_price") == (65,)
    assert one(db, "select count(*) from marts.v_prices") == (64,)
    assert one(
        db, "select count(*) from marts.weekly_commodity_price where state = 'All India'"
    ) == (2,)

    # reconciliation: everything adds up, and the run is logged as a success
    assert stats.details.get("recon_failures") is None
    assert one(db, "select count(*) from ops.recon_results where status = 'fail'") == (0,)
    assert one(
        db, "select status, rows_extracted, rows_loaded, rows_rejected from ops.pipeline_runs"
    ) == (
        "success",
        70,
        65,
        3,
    )
