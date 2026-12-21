"""Backfill history outside Airflow, then run the pipeline on it.

    .venv\\Scripts\\python.exe -m scripts.backfill_history                  # the last 2 years
    .venv\\Scripts\\python.exe -m scripts.backfill_history 2026-11-01 2026-11-30

Safe to stop and rerun: days already fetched are skipped.
"""

from __future__ import annotations

import datetime as dt
import sys

from pipeline import config
from pipeline.backfill import backfill_days, chunks, default_range
from pipeline.extract.datagov_client import DataGovClient
from pipeline.load.postgres import apply_ddl, connect
from pipeline.ops.run_log import logged_run
from pipeline.process import run_pipeline


def main(args: list[str]) -> int:
    if args:
        start, end = (dt.date.fromisoformat(a) for a in args)
    else:
        start, end = default_range(dt.date.today())
    client = DataGovClient(config.api_key())
    problems = []
    for piece_start, piece_end in chunks(start, end):
        report = backfill_days(client, config.RAW_DIR, piece_start, piece_end)
        problems += report["problems"]
        print(
            f"{piece_start}..{piece_end}: fetched {len(report['fetched'])},"
            f" skipped {len(report['skipped'])}, problems {len(report['problems'])}"
        )
    with connect() as conn:
        apply_ddl(conn)
        with logged_run(conn, "backfill_script") as stats:
            run_pipeline(conn, stats)
    print(
        f"loaded into core: {stats.rows_loaded} rows; blocked: {stats.details.get('blocked_dates')}"
    )
    for p in problems:
        print("  problem:", p)
    return 1 if problems or stats.details.get("blocked_dates") else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
