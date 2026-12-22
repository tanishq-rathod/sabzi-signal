"""Time two typical queries on core.fact_daily_price with and without their index.

The index is dropped inside a transaction that is then rolled back, so it is never
really removed. Each query runs 5 times; the median EXPLAIN ANALYZE execution time
is reported.

    .venv\\Scripts\\python.exe -m scripts.measure_indexes
"""

from __future__ import annotations

import json
import statistics

import psycopg

from pipeline.load.postgres import connect

# (what the query does, the index it can use, the SQL)
QUERIES = [
    (
        "one commodity, one year (about 12% of rows)",
        "fact_commodity_date_idx",
        """
        select d.week_start, percentile_cont(0.5) within group (order by f.modal_price_per_kg)
        from core.fact_daily_price f join core.dim_date d using (date_id)
        where f.commodity_id = (select commodity_id from core.dim_commodity
                                where commodity = 'Tomato')
          and f.date_id between 20251201 and 20261130
        group by d.week_start
        """,
    ),
    (
        "one commodity, one month (about 1% of rows)",
        "fact_commodity_date_idx",
        """
        select f.date_id, f.market_id, f.modal_price_per_kg
        from core.fact_daily_price f
        where f.commodity_id = (select commodity_id from core.dim_commodity
                                where commodity = 'Tomato')
          and f.date_id between 20261101 and 20261130
        """,
    ),
    (
        "one market, all dates",
        "fact_market_date_idx",
        """
        select f.date_id, f.commodity_id, f.modal_price_per_kg
        from core.fact_daily_price f
        where f.market_id = (select market_id from core.dim_market
                             where market = 'Azadpur' limit 1)
        order by f.date_id
        """,
    ),
]
RUNS = 5


def timed(conn, sql: str) -> tuple[float, str]:
    """Median execution time (ms) over RUNS runs, and the top plan node of the last run."""
    times, plan = [], ""
    for _ in range(RUNS):
        result = conn.execute(f"explain (analyze, format json) {sql}").fetchone()[0][0]
        times.append(result["Execution Time"])
        plan = json.dumps(result["Plan"])
    scan = "Index Scan" if "Index" in plan else "Seq Scan"
    return statistics.median(times), scan


def main() -> None:
    with connect() as conn:
        rows = conn.execute("select count(*) from core.fact_daily_price").fetchone()[0]
        print(f"core.fact_daily_price: {rows:,} rows\n")
        print(f"{'query':<46}{'without (ms)':>13}{'with (ms)':>11}{'speed-up':>10}")
        for label, index, sql in QUERIES:
            with_ms, scan = timed(conn, sql)
            with conn.transaction():
                conn.execute(f"drop index core.{index}")
                without_ms, _ = timed(conn, sql)
                raise psycopg.Rollback()  # undo the drop: the index is back as it was
            speedup = without_ms / with_ms
            print(f"{label:<46}{without_ms:>13.1f}{with_ms:>11.1f}{speedup:>9.1f}x  ({scan})")


if __name__ == "__main__":
    main()
