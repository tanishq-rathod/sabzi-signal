"""One pass of the pipeline over everything new: raw -> staging -> checks -> core.

Each step only touches what changed, so running it again does nothing new.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import psycopg

from pipeline import config
from pipeline.load.core import load_core_date
from pipeline.load.postgres import apply_ddl, load_new_runs
from pipeline.ops.run_log import RunStats
from pipeline.quality.checks import run_checks
from pipeline.transform.staging import build_changed_dates

SOURCES = ("daily_api", "history_api")


def dates_needing_core(conn: psycopg.Connection, source: str) -> list[dt.date]:
    """Dates whose current staging build isn't in core yet.

    That's new builds, plus dates a critical check blocked last time, so they get
    checked again (and loaded once the problem is fixed).
    """
    rows = conn.execute(
        """
        select b.arrival_date
        from staging.builds b
        where b.source = %s and b.clean > 0
          and not exists (
              select 1 from core.fact_daily_price f
              where f.source = b.source
                and f.date_id = to_char(b.arrival_date, 'YYYYMMDD')::integer
                and f.run_id = b.run_id)
        order by 1
        """,
        (source,),
    ).fetchall()
    return [row[0] for row in rows]


def check_and_load(conn: psycopg.Connection, source: str, day: dt.date, stats: RunStats) -> bool:
    """Run the quality checks; load into core only if no critical check failed."""
    results = run_checks(conn, source, day, stats.run_id)
    failed = [r.name for r in results if r.severity == "critical" and not r.passed]
    if failed:
        stats.details.setdefault("blocked_dates", []).append(f"{source} {day}: {', '.join(failed)}")
        return False
    warnings = [r.name for r in results if r.severity == "warning" and not r.passed]
    if warnings:
        stats.details.setdefault("warnings", []).append(f"{source} {day}: {', '.join(warnings)}")
    stats.rows_loaded += load_core_date(conn, source, day)
    return True


def run_pipeline(conn: psycopg.Connection, stats: RunStats, raw_dir: Path = config.RAW_DIR) -> None:
    apply_ddl(conn)
    loaded = load_new_runs(conn, raw_dir)
    stats.rows_extracted += sum(loaded.loaded.values())
    if loaded.unfinished:
        stats.details["unfinished_runs"] = loaded.unfinished

    for source in SOURCES:
        for counts in build_changed_dates(conn, source).values():
            stats.rows_rejected += counts["rejected"]
            if counts["unmapped_states"]:
                stats.details.setdefault("unmapped_states", []).extend(counts["unmapped_states"])
        for day in dates_needing_core(conn, source):
            check_and_load(conn, source, day, stats)
