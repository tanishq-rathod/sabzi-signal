"""Run one pass of the pipeline outside Airflow: raw -> staging -> checks -> core.

Needs `docker compose up -d`. Safe to run any time; it only processes what's new.
    .venv\\Scripts\\python.exe -m scripts.run_pipeline
    .venv\\Scripts\\python.exe -m scripts.run_pipeline --rebuild   # every date again from raw
Exit code 1 if a date was blocked by a critical quality check.
"""

from __future__ import annotations

import json
import sys

from pipeline.load.postgres import apply_ddl, connect
from pipeline.ops.run_log import logged_run
from pipeline.process import run_pipeline


def main() -> int:
    with connect() as conn:
        apply_ddl(conn)  # the run log needs its table before the run is recorded
        with logged_run(conn, "local_pipeline") as stats:
            run_pipeline(conn, stats, rebuild="--rebuild" in sys.argv)
    print(f"run {stats.run_id}")
    print(
        f"  raw rows loaded: {stats.rows_extracted}, core rows loaded: {stats.rows_loaded},"
        f" rows rejected: {stats.rows_rejected}"
    )
    for key, value in stats.details.items():
        print(f"  {key}: {json.dumps(value, default=str)}")
    return 1 if stats.details.get("blocked_dates") else 0


if __name__ == "__main__":
    sys.exit(main())
