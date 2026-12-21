"""Tests for loading run folders into the raw schema.

These use a real PostgreSQL: a throwaway database `sabzi_test` is created for each
test and dropped afterwards. If PostgreSQL isn't running, they are skipped.
"""

from __future__ import annotations

import json
from pathlib import Path

import psycopg
import pytest

from pipeline import config
from pipeline.load.postgres import apply_ddl, connect, load_new_runs, load_run

FIXTURES = Path(__file__).parent / "fixtures"
TEST_DB = "sabzi_test"


@pytest.fixture
def db():
    try:
        admin = connect("postgres")
    except (psycopg.OperationalError, SystemExit):
        pytest.skip("PostgreSQL is not running (start it with: docker compose up -d)")
    with admin:
        admin.execute(f"drop database if exists {TEST_DB} with (force)")
        admin.execute(f"create database {TEST_DB}")
    conn = connect(TEST_DB)
    apply_ddl(conn)
    yield conn
    conn.close()
    with connect("postgres") as admin:
        admin.execute(f"drop database if exists {TEST_DB} with (force)")


def make_run(root: Path, run_id: str, rows_saved: int | None = None, manifest=True) -> Path:
    """A run folder like the collector writes, with the real 3-row Tomato page."""
    page = json.loads((FIXTURES / "daily_page.json").read_text(encoding="utf-8"))
    run_dir = root / "source=daily" / "date=2026-12-21" / f"run={run_id}"
    run_dir.mkdir(parents=True)
    params = {"filters[commodity]": "Tomato", "limit": 1000}
    (run_dir / "Tomato.json").write_text(json.dumps([{"params": params, "response": page}]))
    if manifest:
        n = len(page["records"]) if rows_saved is None else rows_saved
        body = {"run_id": run_id, "source": "daily_api", "status": "complete", "rows_saved": n}
        (run_dir / "manifest.json").write_text(json.dumps(body))
    return run_dir


def count(conn, table: str) -> int:
    return conn.execute(f"select count(*) from {table}").fetchone()[0]


def test_loads_a_run_exactly_as_saved(db, tmp_path):
    run_dir = make_run(tmp_path, "R1")
    assert load_run(db, run_dir) == 3
    assert count(db, "raw.api_records") == 3

    status, partition = db.execute("select status, partition_date::text from raw.runs").fetchone()
    assert (status, partition) == ("complete", "2026-12-21")

    page = json.loads((FIXTURES / "daily_page.json").read_text(encoding="utf-8"))
    stored = db.execute("select record from raw.api_records order by id").fetchall()
    assert [row[0] for row in stored] == page["records"]


def test_loading_the_same_run_twice_adds_nothing(db, tmp_path):
    run_dir = make_run(tmp_path, "R1")
    load_run(db, run_dir)
    assert load_run(db, run_dir) is None
    assert count(db, "raw.api_records") == 3
    assert count(db, "raw.runs") == 1


def test_count_mismatch_keeps_nothing_from_that_run(db, tmp_path):
    run_dir = make_run(tmp_path, "BAD", rows_saved=5)  # manifest says 5, files have 3
    with pytest.raises(ValueError, match="manifest says 5"):
        load_run(db, run_dir)
    assert count(db, "raw.runs") == 0
    assert count(db, "raw.api_records") == 0


def test_folder_without_manifest_is_not_loaded(db, tmp_path):
    make_run(tmp_path, "DONE")
    make_run(tmp_path, "HALF", manifest=False)
    summary = load_new_runs(db, tmp_path)
    assert list(summary.loaded) == ["date=2026-12-21/run=DONE"]
    assert summary.unfinished == ["date=2026-12-21/run=HALF"]


def test_api_key_never_reaches_the_database(db, tmp_path):
    run_dir = make_run(tmp_path, "R1")
    saved = json.loads((run_dir / "Tomato.json").read_text())
    saved[0]["params"]["api-key"] = "secret123"
    (run_dir / "Tomato.json").write_text(json.dumps(saved))
    load_run(db, run_dir)
    keys = db.execute("select distinct jsonb_object_keys(request_params) from raw.api_records")
    assert "api-key" not in {row[0] for row in keys}


def test_ddl_can_run_again(db):
    assert apply_ddl(db) == [p.name for p in sorted((config.SQL_DIR / "ddl").glob("*.sql"))]
