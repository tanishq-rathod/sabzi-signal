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
    finish_run(conn, stats, "failed" if stats.details.get("blocked_dates") else "success")
