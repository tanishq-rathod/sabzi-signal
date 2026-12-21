"""Data quality checks on one (source, date) of staging.prices.

Bad single rows are already rejected by cleaning (and kept in staging.rejected_rows).
Critical checks look for problems with the whole day: too many rejected rows, or a
bad row that got past cleaning (which would mean a bug). If any critical check fails,
that date is not loaded into core. Warnings are recorded and the run carries on.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

import psycopg

from pipeline import config
from pipeline.load.locks import lock_date

DAY_FILTER = "source = %(source)s and arrival_date = %(day)s"

# Each critical check counts the rows that break a rule.
CRITICAL_CHECKS = {
    "required_fields_present": f"""
        select count(*) from staging.prices where {DAY_FILTER}
        and '' in (state, district, market, commodity, variety, grade)""",
    "prices_positive": f"""
        select count(*) from staging.prices where {DAY_FILTER}
        and (min_price <= 0 or max_price <= 0 or modal_price <= 0)""",
    "min_le_modal_le_max": f"""
        select count(*) from staging.prices where {DAY_FILTER}
        and not (min_price <= modal_price and modal_price <= max_price)""",
    # The data is dated in Indian time; the database clock runs in UTC.
    "arrival_date_not_in_future": f"""
        select count(*) from staging.prices where {DAY_FILTER}
        and arrival_date > (now() at time zone 'Asia/Kolkata')::date""",
}


@dataclass
class CheckResult:
    name: str
    severity: str  # "critical" or "warning"
    passed: bool
    failed_rows: int
    details: str = ""


def _plausible_price(conn: psycopg.Connection, params: dict) -> CheckResult:
    """Flag rows whose modal price per kg is outside the range for that commodity."""
    ranges = [(c, lo, hi) for c, (lo, hi) in config.PLAUSIBLE_RS_PER_KG.items()]
    flagged = conn.execute(
        """
        insert into ops.flagged_rows
            (source, arrival_date, state, district, market, commodity, variety, grade,
             check_name, value)
        select s.source, s.arrival_date, s.state, s.district, s.market, s.commodity,
               s.variety, s.grade, 'modal_price_plausible', s.modal_price_per_kg
        from staging.prices s
        join (select * from unnest(%(names)s::text[], %(lows)s::numeric[], %(highs)s::numeric[]))
             as r (commodity, low, high) using (commodity)
        where s.source = %(source)s and s.arrival_date = %(day)s
          and (s.modal_price_per_kg < r.low or s.modal_price_per_kg > r.high)
        """,
        {
            **params,
            "names": [c for c, _, _ in ranges],
            "lows": [lo for _, lo, _ in ranges],
            "highs": [hi for _, _, hi in ranges],
        },
    ).rowcount
    return CheckResult(
        "modal_price_plausible",
        "warning",
        flagged == 0,
        flagged,
        "rows outside config.PLAUSIBLE_RS_PER_KG; listed in ops.flagged_rows",
    )


def _row_count_vs_usual(conn: psycopg.Connection, params: dict) -> CheckResult:
    """Compare the day's clean rows with the same weekday in the previous 4 weeks.

    Same weekday, because Sundays naturally have about half the rows of a weekday.
    """
    today, usual = conn.execute(
        """
        select (select clean from staging.builds
                where source = %(source)s and arrival_date = %(day)s),
               (select avg(clean) from staging.builds
                where source = %(source)s
                  and arrival_date in (%(day)s::date - 7, %(day)s::date - 14,
                                       %(day)s::date - 21, %(day)s::date - 28))
        """,
        params,
    ).fetchone()
    if usual is None:
        return CheckResult("row_count_vs_usual", "warning", True, 0, "no earlier weeks to compare")
    change = (today - float(usual)) / float(usual)
    ok = abs(change) <= config.ROW_COUNT_TOLERANCE
    details = f"{today} rows vs usual {float(usual):.0f} ({change:+.0%})"
    return CheckResult("row_count_vs_usual", "warning", ok, 0 if ok else today, details)


def _rejected_share(conn: psycopg.Connection, params: dict) -> CheckResult:
    """Critical if cleaning rejected too many of the day's in-scope rows."""
    rejected, in_scope = conn.execute(
        """select rejected, input - out_of_scope from staging.builds
           where source = %(source)s and arrival_date = %(day)s""",
        params,
    ).fetchone()
    share = rejected / in_scope if in_scope else 0.0
    ok = share <= config.MAX_REJECTED_SHARE
    details = f"{rejected} of {in_scope} rows rejected ({share:.1%})"
    return CheckResult("rejected_share_below_limit", "critical", ok, 0 if ok else rejected, details)


def run_checks(
    conn: psycopg.Connection, source: str, day: dt.date, run_id: str
) -> list[CheckResult]:
    """Run every check for one source and date, and record the results in ops."""
    params = {"source": source, "day": day}
    results = []
    with conn.transaction():
        lock_date(conn, "checks", source, day)
        for name, sql in CRITICAL_CHECKS.items():
            failed = conn.execute(sql, params).fetchone()[0]
            results.append(CheckResult(name, "critical", failed == 0, failed))
        results.append(_rejected_share(conn, params))
        conn.execute(f"delete from ops.flagged_rows where {DAY_FILTER}", params)
        results.append(_plausible_price(conn, params))
        results.append(_row_count_vs_usual(conn, params))
        with conn.cursor() as cur:
            cur.executemany(
                """
                insert into ops.dq_results (run_id, source, arrival_date, check_name, severity,
                                            status, failed_rows, details)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (
                        run_id,
                        source,
                        day,
                        r.name,
                        r.severity,
                        "pass" if r.passed else "fail",
                        r.failed_rows,
                        r.details,
                    )
                    for r in results
                ],
            )
    return results
