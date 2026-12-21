"""Advisory locks, so two pipeline runs never rewrite the same rows at once.

Delete-then-insert is only safe if nobody else is doing the same date at the same
time: otherwise run B's delete misses run A's uncommitted rows, and B's insert then
hits the primary key (docs/incidents/2026-12-22-concurrent-runs-same-date.md).
A transaction-level advisory lock makes the second run wait until the first commits.
The lock is released automatically when the transaction ends.
"""

from __future__ import annotations

import datetime as dt

import psycopg


def lock_date(conn: psycopg.Connection, layer: str, source: str, day: dt.date) -> None:
    """Wait for, then hold until commit, the lock for one layer/source/date."""
    conn.execute(
        "select pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"{layer}:{source}:{day.isoformat()}",),
    )


def lock_all(conn: psycopg.Connection, name: str) -> None:
    """Wait for, then hold until commit, a lock for a whole job such as the marts rebuild."""
    conn.execute("select pg_advisory_xact_lock(hashtextextended(%s, 0))", (name,))
