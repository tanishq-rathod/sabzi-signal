"""historical_backfill: load past days from the history API (manual trigger only).

    plan -> fetch_chunk (one task per month, one at a time) -> process -> log_run

Params start_date / end_date (YYYY-MM-DD); empty means the last 2 years.
Safe to rerun and resumable: days already fetched are skipped. `process` runs
even if a chunk failed, so whatever was fetched still gets loaded.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

from pipeline.ops.run_log import airflow_failure_callback

JOB = "historical_backfill"


def _run_id() -> str:
    return get_current_context()["run_id"]


@dag(
    dag_id=JOB,
    schedule=None,  # manual: trigger with a date range when needed
    start_date=pendulum.datetime(2026, 12, 22, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param("", type="string", description="YYYY-MM-DD; empty = 2 years ago"),
        "end_date": Param("", type="string", description="YYYY-MM-DD; empty = 2 days ago"),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=20),
        "on_failure_callback": airflow_failure_callback,
    },
    tags=["sabzi-signal"],
)
def historical_backfill():
    @task
    def plan() -> list[list[str]]:
        import datetime as dt

        from pipeline.backfill import chunks, default_range
        from pipeline.load.postgres import apply_ddl, connect
        from pipeline.ops.run_log import start_run

        params = get_current_context()["params"]
        start, end = default_range(dt.date.today())
        if params["start_date"]:
            start = dt.date.fromisoformat(params["start_date"])
        if params["end_date"]:
            end = dt.date.fromisoformat(params["end_date"])
        with connect() as conn:
            apply_ddl(conn)
            start_run(conn, JOB, _run_id())
        return [[a.isoformat(), b.isoformat()] for a, b in chunks(start, end)]

    # One chunk at a time, to go easy on the API.
    @task(max_active_tis_per_dagrun=1)
    def fetch_chunk(chunk: list[str]) -> None:
        import datetime as dt

        from pipeline import config
        from pipeline.backfill import backfill_days
        from pipeline.extract.datagov_client import DataGovClient
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run

        start, end = (dt.date.fromisoformat(d) for d in chunk)
        report = backfill_days(DataGovClient(config.api_key()), config.RAW_DIR, start, end)
        with connect() as conn:
            add_to_run(conn, RunStats(_run_id(), details={"fetch_problems": report["problems"]}))

    @task(trigger_rule="all_done")
    def process() -> None:
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run
        from pipeline.process import run_pipeline

        with connect() as conn:
            stats = RunStats(_run_id())
            run_pipeline(conn, stats)
            add_to_run(conn, stats)

    @task(trigger_rule="all_done", retries=0)
    def log_run() -> None:
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import close_run

        with connect() as conn:
            status = close_run(conn, _run_id())
        if status != "success":
            raise RuntimeError("backfill failed or a date was blocked: see ops.pipeline_runs")

    fetch_chunk.expand(chunk=plan()) >> process() >> log_run()


historical_backfill()
