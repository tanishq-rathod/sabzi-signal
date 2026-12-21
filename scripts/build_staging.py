"""Clean raw data into staging.prices, for every date with a newer complete run.

Run after scripts.load_raw (with `docker compose up -d` running):
    .venv\\Scripts\\python.exe -m scripts.build_staging
"""

from __future__ import annotations

from pipeline.load.postgres import apply_ddl, connect
from pipeline.transform.staging import build_changed_dates


def main() -> None:
    with connect() as conn:
        apply_ddl(conn)
        built = build_changed_dates(conn, "daily_api")
        for day, c in built.items():
            print(
                f"  {day}: run {c['run_id']}: {c['input']} in = {c['out_of_scope']} out of scope"
                f" + {c['duplicates']} duplicates + {c['rejected']} rejected + {c['clean']} clean"
            )
            if c["unmapped_states"]:
                print(f"    state names not in mappings/states.csv: {c['unmapped_states']}")
        print(f"{len(built)} dates built" if built else "nothing new to build")


if __name__ == "__main__":
    main()
