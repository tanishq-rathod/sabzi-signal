"""Load saved collector runs (data/raw/...) into the raw schema in PostgreSQL."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from pipeline import config


def connect(dbname: str | None = None) -> psycopg.Connection:
    # Autocommit, so each `with conn.transaction()` block is one real transaction.
    return psycopg.connect(**config.db_params(dbname), autocommit=True)


def apply_ddl(conn: psycopg.Connection) -> list[str]:
    """Run every sql/ddl/*.sql file in name order. They only create what's missing."""
    applied = []
    for path in sorted((config.SQL_DIR / "ddl").glob("*.sql")):
        conn.execute(path.read_text(encoding="utf-8"))
        applied.append(path.name)
    return applied


def load_run(conn: psycopg.Connection, run_dir: Path) -> int | None:
    """Load one run folder. Returns the rows loaded, or None if it was loaded before.

    The run and its records go in as one transaction, and the record count has to
    match the manifest. If anything is off, nothing from this run is kept.
    """
    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
    source, run_id = manifest["source"], manifest["run_id"]
    partition_date = run_dir.parent.name.removeprefix("date=")

    with conn.transaction():
        inserted = conn.execute(
            """
            insert into raw.runs (source, run_id, partition_date, status, rows_saved, manifest)
            values (%s, %s, %s, %s, %s, %s)
            on conflict (source, run_id) do nothing
            """,
            (
                source,
                run_id,
                partition_date,
                manifest["status"],
                manifest["rows_saved"],
                Jsonb(manifest),
            ),
        ).rowcount
        if inserted == 0:
            return None  # already loaded: loading twice must not duplicate anything

        rows = 0
        copy_sql = "copy raw.api_records (_source, _run_id, request_params, record) from stdin"
        with conn.cursor() as cur, cur.copy(copy_sql) as copy:
            for path in sorted(run_dir.glob("*.json")):
                if path.name == "manifest.json":
                    continue
                for item in json.loads(path.read_text(encoding="utf-8")):
                    # The collector never saves the key, but make sure it can't reach the DB.
                    params = {k: v for k, v in item["params"].items() if k != "api-key"}
                    params_json = json.dumps(params)
                    for record in item["response"].get("records", []):
                        copy.write_row(
                            (source, run_id, params_json, json.dumps(record, ensure_ascii=False))
                        )
                        rows += 1

        if rows != manifest["rows_saved"]:
            raise ValueError(
                f"{run_dir.name}: {rows} records in the files, manifest says "
                f"{manifest['rows_saved']}. Nothing from this run was loaded."
            )
    return rows


@dataclass
class LoadSummary:
    loaded: dict[str, int] = field(default_factory=dict)  # run folder -> rows loaded now
    already_loaded: int = 0
    unfinished: list[str] = field(default_factory=list)  # folders without manifest.json


def load_new_runs(conn: psycopg.Connection, raw_dir: Path = config.RAW_DIR) -> LoadSummary:
    """Load every run folder under raw_dir that isn't in the database yet."""
    summary = LoadSummary()
    for run_dir in sorted(raw_dir.glob("source=*/date=*/run=*")):
        label = f"{run_dir.parent.name}/{run_dir.name}"
        if not (run_dir / "manifest.json").exists():
            # Still being written, or the collector crashed: don't load half a run.
            summary.unfinished.append(label)
            continue
        rows = load_run(conn, run_dir)
        if rows is None:
            summary.already_loaded += 1
        else:
            summary.loaded[label] = rows
    return summary
