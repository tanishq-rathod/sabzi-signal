"""Record each pipeline run in ops.pipeline_runs."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime

import psycopg
from psycopg.types.json import Jsonb


@dataclass
class RunStats:
    run_id: str
    rows_extracted: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0
    details: dict = field(default_factory=dict)


def problems_found(details: dict) -> bool:
    """A run fails if a date was blocked by a critical check or rows didn't reconcile."""
    return bool(details.get("blocked_dates") or details.get("recon_failures"))


def start_run(conn: psycopg.Connection, job: str, run_id: str | None = None) -> str:
    run_id = run_id or f"{job}_{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    conn.execute(
        """
        insert into ops.pipeline_runs (run_id, job, status) values (%s, %s, 'running')
        on conflict (run_id) do update set status = 'running', started_at = now(),
            finished_at = null
        """,
        (run_id, job),
    )
    return run_id


def finish_run(conn: psycopg.Connection, stats: RunStats, status: str) -> None:
    conn.execute(
        """
        update ops.pipeline_runs
        set finished_at = now(), status = %s, rows_extracted = %s, rows_loaded = %s,
            rows_rejected = %s, details = %s
        where run_id = %s
        """,
        (
            status,
            stats.rows_extracted,
            stats.rows_loaded,
            stats.rows_rejected,
            Jsonb(stats.details),
            stats.run_id,
        ),
    )


def add_to_run(conn: psycopg.Connection, stats: RunStats) -> None:
    """Add one step's counts and notes to its run (Airflow runs each step as a task)."""
    with conn.transaction():
        row = conn.execute(
            "select details from ops.pipeline_runs where run_id = %s for update", (stats.run_id,)
        ).fetchone()
        details = (row[0] if row else None) or {}
        for key, value in stats.details.items():
            if isinstance(value, list):
                details[key] = details.get(key, []) + value
            else:
                details[key] = value
        conn.execute(
            """
            update ops.pipeline_runs
            set rows_extracted = coalesce(rows_extracted, 0) + %s,
                rows_loaded = coalesce(rows_loaded, 0) + %s,
                rows_rejected = coalesce(rows_rejected, 0) + %s,
                details = %s
            where run_id = %s
            """,
            (
                stats.rows_extracted,
                stats.rows_loaded,
                stats.rows_rejected,
                Jsonb(details),
                stats.run_id,
            ),
        )


def close_run(conn: psycopg.Connection, run_id: str) -> str:
    """Set the final status: failed if a step failed or a date was blocked."""
    status, details = conn.execute(
        "select status, details from ops.pipeline_runs where run_id = %s", (run_id,)
    ).fetchone()
    details = details or {}
    final = "failed" if status == "failed" or problems_found(details) else "success"
    conn.execute(
        "update ops.pipeline_runs set status = %s, finished_at = now() where run_id = %s",
        (final, run_id),
    )
    return final


def mark_failed(conn: psycopg.Connection, run_id: str, step: str, error: str) -> None:
    """Record that a step failed (used by the Airflow failure callback)."""
    add_to_run(conn, RunStats(run_id, details={"failures": [f"{step}: {error}"]}))
    conn.execute("update ops.pipeline_runs set status = 'failed' where run_id = %s", (run_id,))


def airflow_failure_callback(context) -> None:
    """Airflow task failure callback: note which task failed, and why, in ops."""
    from pipeline.load.postgres import connect

    with connect() as conn:
        mark_failed(
            conn, context["run_id"], context["ti"].task_id, str(context.get("exception"))[:500]
        )


@contextmanager
def logged_run(conn: psycopg.Connection, job: str, run_id: str | None = None) -> Iterator[RunStats]:
    """Wrap a pipeline run: 'running' at the start, then 'success' or 'failed' at the end.

    On an exception the run is marked failed with the error, and the error is re-raised.
    """
    stats = RunStats(start_run(conn, job, run_id))
    try:
        yield stats
    except Exception as exc:
        stats.details["error"] = f"{type(exc).__name__}: {exc}"
        finish_run(conn, stats, "failed")
        raise
    finish_run(conn, stats, "failed" if problems_found(stats.details) else "success")
