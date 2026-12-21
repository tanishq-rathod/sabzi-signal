"""Load staging rows into the core star schema."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from pathlib import Path

import psycopg

from pipeline import config
from pipeline.load.locks import lock_date


def sql_statements(path: Path) -> list[str]:
    """Split a .sql file into statements (our SQL files have no ';' inside strings)."""
    text = "\n".join(
        line for line in path.read_text(encoding="utf-8").splitlines() if not line.startswith("--")
    )
    return [s.strip() for s in text.split(";") if s.strip()]


def run_sql_file(
    conn: psycopg.Connection, path: Path, params: dict, lock: Callable[[], None] | None = None
) -> None:
    """Run every statement of a SQL file with the same parameters, in one transaction.

    `lock` runs first inside the transaction, to take an advisory lock.
    """
    with conn.transaction():
        if lock:
            lock()
        for statement in sql_statements(path):
            conn.execute(statement, params)


def load_core_date(conn: psycopg.Connection, source: str, day: dt.date) -> int:
    """Replace core facts for one source and date. Returns the fact rows now loaded."""
    run_sql_file(
        conn,
        config.SQL_DIR / "core" / "load_core.sql",
        {"source": source, "day": day},
        lock=lambda: lock_date(conn, "core", source, day),
    )
    return conn.execute(
        "select count(*) from core.fact_daily_price where source = %s and date_id = %s",
        (source, int(day.strftime("%Y%m%d"))),
    ).fetchone()[0]
