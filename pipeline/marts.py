"""Rebuild the marts from core."""

from __future__ import annotations

import psycopg

from pipeline import config
from pipeline.load.core import run_sql_file
from pipeline.load.locks import lock_all

SPIKE_THRESHOLD = 0.3  # a week 30% above its 8-week baseline counts as a spike
MIN_MARKETS = 10  # days with fewer reporting markets are left out of market_spread


def build_marts(conn: psycopg.Connection) -> dict[str, int]:
    """Rebuild every mart in one transaction. Returns the row count of each."""
    run_sql_file(
        conn,
        config.SQL_DIR / "marts" / "build_marts.sql",
        {"spike_threshold": SPIKE_THRESHOLD, "min_markets": MIN_MARKETS},
        lock=lambda: lock_all(conn, "marts"),
    )
    tables = ("weekly_commodity_price", "price_spikes", "market_spread")
    return {t: conn.execute(f"select count(*) from marts.{t}").fetchone()[0] for t in tables}
