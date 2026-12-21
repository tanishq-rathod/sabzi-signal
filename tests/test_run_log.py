"""Tests for the run-log helpers the Airflow tasks use (real PostgreSQL)."""

from __future__ import annotations

from pipeline.ops.run_log import RunStats, add_to_run, close_run, mark_failed, start_run


def run_row(db, run_id):
    return db.execute(
        """select status, rows_extracted, rows_loaded, details
           from ops.pipeline_runs where run_id = %s""",
        (run_id,),
    ).fetchone()


def test_steps_add_up_into_one_run(db):
    run_id = start_run(db, "daily_ingest", "run-1")
    add_to_run(db, RunStats(run_id, rows_extracted=10, details={"warnings": ["a"]}))
    add_to_run(db, RunStats(run_id, rows_loaded=7, details={"warnings": ["b"]}))
    assert close_run(db, run_id) == "success"
    status, extracted, loaded, details = run_row(db, run_id)
    assert (status, extracted, loaded) == ("success", 10, 7)
    assert details["warnings"] == ["a", "b"]


def test_a_blocked_date_fails_the_run(db):
    run_id = start_run(db, "daily_ingest", "run-2")
    add_to_run(db, RunStats(run_id, details={"blocked_dates": ["daily_api 2026-12-21: x"]}))
    assert close_run(db, run_id) == "failed"


def test_failure_callback_is_recorded(db):
    run_id = start_run(db, "daily_ingest", "run-3")
    mark_failed(db, run_id, "extract", "HTTP 503")
    assert close_run(db, run_id) == "failed"
    assert run_row(db, run_id)[3]["failures"] == ["extract: HTTP 503"]
