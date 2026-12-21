"""Collect today's daily feed into data/raw (no database or Airflow needed).

Run from the repo root:  .venv\\Scripts\\python.exe -m scripts.collect_today
Exit code 0 = all checks passed, 1 = something is missing (see manifest.json).
"""

from __future__ import annotations

import sys

from pipeline import config
from pipeline.extract.collect import collect_daily
from pipeline.extract.datagov_client import DataGovClient


def main() -> int:
    client = DataGovClient(config.api_key())
    run_dir, manifest = collect_daily(client, config.RAW_DIR)
    where = run_dir.relative_to(config.REPO_ROOT)
    print(f"{manifest['status']}: {manifest['rows_saved']} rows -> {where}")
    for p in manifest["problems"]:
        print(f"  problem: {p}")
    return 0 if manifest["status"] == "complete" else 1


if __name__ == "__main__":
    sys.exit(main())
