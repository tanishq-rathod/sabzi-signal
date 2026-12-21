"""Create the raw tables if needed and load any new collector runs into them.

Safe to run as often as you like: runs already in the database are skipped.

Run from the repo root (with `docker compose up -d` running):
    .venv\\Scripts\\python.exe -m scripts.load_raw
"""

from __future__ import annotations

from pipeline.load.postgres import apply_ddl, connect, load_new_runs


def main() -> None:
    with connect() as conn:
        print("tables ready:", ", ".join(apply_ddl(conn)))
        summary = load_new_runs(conn)
        for run, rows in summary.loaded.items():
            print(f"  loaded {run}: {rows} rows")
        print(f"{len(summary.loaded)} runs loaded, {summary.already_loaded} already loaded")
        for run in summary.unfinished:
            print(f"  skipped (no manifest.json yet): {run}")


if __name__ == "__main__":
    main()
