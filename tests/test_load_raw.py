"""Tests for loading run folders into the raw schema (real PostgreSQL, see conftest)."""

from __future__ import annotations

import json

import pytest
from conftest import fixture_records

from pipeline import config
from pipeline.load.postgres import apply_ddl, load_new_runs, load_run


def count(conn, table: str) -> int:
    return conn.execute(f"select count(*) from {table}").fetchone()[0]


def test_loads_a_run_exactly_as_saved(db, make_run):
    assert load_run(db, make_run("R1")) == 3
    assert count(db, "raw.api_records") == 3

    status, partition = db.execute("select status, partition_date::text from raw.runs").fetchone()
    assert (status, partition) == ("complete", "2026-12-21")

    stored = db.execute("select record from raw.api_records order by id").fetchall()
    assert [row[0] for row in stored] == fixture_records()


def test_loading_the_same_run_twice_adds_nothing(db, make_run):
    run_dir = make_run("R1")
    load_run(db, run_dir)
    assert load_run(db, run_dir) is None
    assert count(db, "raw.api_records") == 3
    assert count(db, "raw.runs") == 1


def test_count_mismatch_keeps_nothing_from_that_run(db, make_run):
    run_dir = make_run("BAD", rows_saved=5)  # manifest says 5, files have 3
    with pytest.raises(ValueError, match="manifest says 5"):
        load_run(db, run_dir)
    assert count(db, "raw.runs") == 0
    assert count(db, "raw.api_records") == 0


def test_folder_without_manifest_is_not_loaded(db, make_run, tmp_path):
    make_run("DONE")
    make_run("HALF", manifest=False)
    summary = load_new_runs(db, tmp_path)
    assert list(summary.loaded) == ["date=2026-12-21/run=DONE"]
    assert summary.unfinished == ["date=2026-12-21/run=HALF"]


def test_api_key_never_reaches_the_database(db, make_run):
    run_dir = make_run("R1")
    saved = json.loads((run_dir / "Tomato.json").read_text())
    saved[0]["params"]["api-key"] = "secret123"
    (run_dir / "Tomato.json").write_text(json.dumps(saved))
    load_run(db, run_dir)
    keys = db.execute("select distinct jsonb_object_keys(request_params) from raw.api_records")
    assert "api-key" not in {row[0] for row in keys}


def test_ddl_can_run_again(db):
    assert apply_ddl(db) == [p.name for p in sorted((config.SQL_DIR / "ddl").glob("*.sql"))]
