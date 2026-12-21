"""Reconciliation: follow every date's rows from the API to core and check they add up.

1. manifest_vs_raw     rows the collector saved  = rows loaded into raw
2. raw_vs_staging      raw rows of the run used  = staging build input
3. staging_buckets     input = out_of_scope + duplicates + rejected + clean
4. staging_vs_core     staging rows and sum(modal_price) = core rows and sum
                       (only for dates in core; a blocked date isn't there on purpose)
"""

from __future__ import annotations

import psycopg

# Each query returns (source, arrival_date, value_a, value_b) for every date checked.
CHECKS = {
    "manifest_vs_raw": """
        select r.source, r.partition_date, r.rows_saved, count(a.id)
        from raw.runs r
        left join raw.api_records a on a._source = r.source and a._run_id = r.run_id
        group by r.source, r.partition_date, r.run_id, r.rows_saved
    """,
    "raw_vs_staging": """
        select b.source, b.arrival_date, count(a.id), b.input
        from staging.builds b
        left join raw.api_records a on a._source = b.source and a._run_id = b.run_id
        group by b.source, b.arrival_date, b.input
    """,
    "staging_buckets": """
        select source, arrival_date, input, out_of_scope + duplicates + rejected + clean
        from staging.builds
    """,
    "staging_vs_core_rows": """
        select s.source, s.arrival_date, count(*), c.n
        from staging.prices s
        join (select source, date_id, count(*) as n from core.fact_daily_price
              group by source, date_id) c
          on c.source = s.source and c.date_id = to_char(s.arrival_date, 'YYYYMMDD')::integer
        group by s.source, s.arrival_date, c.n
    """,
    "staging_vs_core_modal_sum": """
        select s.source, s.arrival_date, sum(s.modal_price), c.total
        from staging.prices s
        join (select source, date_id, sum(modal_price) as total from core.fact_daily_price
              group by source, date_id) c
          on c.source = s.source and c.date_id = to_char(s.arrival_date, 'YYYYMMDD')::integer
        group by s.source, s.arrival_date, c.total
    """,
}


def reconcile(conn: psycopg.Connection, run_id: str) -> dict[str, dict[str, int]]:
    """Run every check over every date. Stores a summary per check and each failing date."""
    summary = {}
    with conn.transaction():
        for name, sql in CHECKS.items():
            rows = conn.execute(sql).fetchall()
            failures = [(src, day, a, b) for src, day, a, b in rows if a != b]
            summary[name] = {"dates_checked": len(rows), "dates_failed": len(failures)}
            conn.execute(
                """insert into ops.recon_results
                       (run_id, check_name, value_a, value_b, diff, status)
                   values (%s, %s, %s, %s, %s, %s)""",
                (
                    run_id,
                    name,
                    len(rows),
                    len(rows) - len(failures),
                    len(failures),
                    "fail" if failures else "pass",
                ),
            )
            with conn.cursor() as cur:
                cur.executemany(
                    """insert into ops.recon_results
                           (run_id, source, arrival_date, check_name, value_a, value_b,
                            diff, status)
                       values (%s, %s, %s, %s, %s, %s, %s, 'fail')""",
                    [
                        (run_id, src, day, name, a, b, (a or 0) - (b or 0))
                        for src, day, a, b in failures
                    ],
                )
    return summary
