"""The pipeline's steps: raw -> staging -> checks -> core -> marts -> reconcile.

Each step only touches what changed, so running it again does nothing new.
Airflow runs them as separate tasks (dags/daily_ingest.py); run_pipeline()
runs them in one go for scripts and tests.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import psycopg

from pipeline import config
from pipeline.load.core import load_core_date
from pipeline.load.postgres import apply_ddl, load_new_runs
from pipeline.marts import build_marts
from pipeline.ops.run_log import RunStats
from pipeline.quality.checks import run_checks
from pipeline.quality.reconcile import reconcile
from pipeline.transform.staging import build_changed_dates

SOURCES = ("daily_api", "history_api")


def load_raw_step(
    conn: psycopg.Connection, stats: RunStats, raw_dir: Path = config.RAW_DIR
) -> None:
    """Load every finished run folder that isn't in raw yet."""
    apply_ddl(conn)
    loaded = load_new_runs(conn, raw_dir)
    stats.rows_extracted += sum(loaded.loaded.values())
    if loaded.unfinished:
        stats.details["unfinished_runs"] = loaded.unfinished


def staging_step(conn: psycopg.Connection, stats: RunStats, rebuild: bool = False) -> None:
    """Rebuild staging for every date that has a newer complete run.

    rebuild=True rebuilds every date from raw, e.g. after a change to the cleaning.
    """
    if rebuild:
        conn.execute("delete from staging.builds")
    for source in SOURCES:
        for counts in build_changed_dates(conn, source).values():
            stats.rows_rejected += counts["rejected"]
            if counts["unmapped_states"]:
                stats.details.setdefault("unmapped_states", []).extend(counts["unmapped_states"])


def dates_needing_core(conn: psycopg.Connection, source: str) -> list[dt.date]:
    """Dates whose current staging build isn't in core yet.

    That's new builds (including a rebuild of the same run, e.g. after a cleaning
    fix), plus dates a critical check blocked last time, so they get checked again.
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
                and f.run_id = b.run_id
                and f.loaded_at >= b.built_at)
        order by 1
        """,
        (source,),
    ).fetchall()
    return [row[0] for row in rows]


def checks_step(conn: psycopg.Connection, stats: RunStats) -> list[tuple[str, dt.date]]:
    """Check every date waiting for core. Returns the (source, date) pairs that passed."""
    passed = []
    for source in SOURCES:
        for day in dates_needing_core(conn, source):
            results = run_checks(conn, source, day, stats.run_id)
            failed = [r.name for r in results if r.severity == "critical" and not r.passed]
            warned = [r.name for r in results if r.severity == "warning" and not r.passed]
            if failed:
                stats.details.setdefault("blocked_dates", []).append(
                    f"{source} {day}: {', '.join(failed)}"
                )
                continue
            if warned:
                stats.details.setdefault("warnings", []).append(
                    f"{source} {day}: {', '.join(warned)}"
                )
            passed.append((source, day))
    return passed


def core_step(conn: psycopg.Connection, stats: RunStats, dates: list[tuple[str, dt.date]]) -> None:
    for source, day in dates:
        stats.rows_loaded += load_core_date(conn, source, day)


def marts_step(conn: psycopg.Connection, stats: RunStats) -> None:
    stats.details["marts"] = build_marts(conn)


def reconcile_step(conn: psycopg.Connection, stats: RunStats) -> None:
    """Check every date's rows add up from the API to core; any gap fails the run."""
    summary = reconcile(conn, stats.run_id)
    failed = [
        f"{name}: {s['dates_failed']} dates" for name, s in summary.items() if s["dates_failed"]
    ]
    if failed:
        stats.details.setdefault("recon_failures", []).extend(failed)


def run_pipeline(
    conn: psycopg.Connection,
    stats: RunStats,
    raw_dir: Path = config.RAW_DIR,
    rebuild: bool = False,
) -> None:
    """All steps in order, for scripts and tests."""
    load_raw_step(conn, stats, raw_dir)
    staging_step(conn, stats, rebuild)
    core_step(conn, stats, checks_step(conn, stats))
    marts_step(conn, stats)
    reconcile_step(conn, stats)
