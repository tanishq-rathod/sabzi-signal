"""daily_ingest: collect the daily feed and push everything new through the pipeline.

    extract -> load_raw -> transform_staging -> quality_checks -> load_core
            -> build_marts -> reconcile -> log_run

Every step only handles what's new, so a rerun is safe. Each run is recorded in
ops.pipeline_runs; a failing task records its error there through the callback.
The pipeline code is imported inside the tasks so parsing this file stays fast.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from pipeline.ops.run_log import airflow_failure_callback

JOB = "daily_ingest"


def _run_id() -> str:
    return get_current_context()["run_id"]


@dag(
    dag_id=JOB,
    # 6:30 pm and 11:30 pm Indian time: the feed keeps updating into the night.
    schedule="30 18,23 * * *",
    start_date=pendulum.datetime(2026, 12, 22, tz="Asia/Kolkata"),
    catchup=False,  # the daily feed only shows today, so past runs can't be made up
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=20),
        "on_failure_callback": airflow_failure_callback,
    },
    tags=["sabzi-signal"],
)
def daily_ingest():
    @task
    def extract() -> str:
        from pipeline import config
        from pipeline.extract.collect import collect_daily
        from pipeline.extract.datagov_client import DataGovClient
        from pipeline.load.postgres import apply_ddl, connect
        from pipeline.ops.run_log import start_run

        with connect() as conn:
            apply_ddl(conn)
            start_run(conn, JOB, _run_id())
        run_dir, manifest = collect_daily(DataGovClient(config.api_key()), config.RAW_DIR)
        if manifest["status"] != "complete":
            # Saved anyway (raw keeps everything), but staging won't use it: retry.
            raise RuntimeError(f"collection {manifest['status']}: {manifest['problems'][:3]}")
        return str(run_dir)

    @task
    def load_raw(_run_dir: str) -> None:
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run
        from pipeline.process import load_raw_step

        with connect() as conn:
            stats = RunStats(_run_id())
            load_raw_step(conn, stats)
            add_to_run(conn, stats)

    @task
    def transform_staging() -> None:
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run
        from pipeline.process import staging_step

        with connect() as conn:
            stats = RunStats(_run_id())
            staging_step(conn, stats)
            add_to_run(conn, stats)

    @task
    def quality_checks() -> list[list[str]]:
        """Returns the (source, date) pairs that passed; blocked dates are recorded."""
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run
        from pipeline.process import checks_step

        with connect() as conn:
            stats = RunStats(_run_id())
            passed = checks_step(conn, stats)
            add_to_run(conn, stats)
        return [[source, day.isoformat()] for source, day in passed]

    @task
    def load_core(passed: list[list[str]]) -> None:
        import datetime as dt

        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run
        from pipeline.process import core_step

        with connect() as conn:
            stats = RunStats(_run_id())
            core_step(conn, stats, [(s, dt.date.fromisoformat(d)) for s, d in passed])
            add_to_run(conn, stats)

    @task
    def build_marts() -> None:
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run
        from pipeline.process import marts_step

        with connect() as conn:
            stats = RunStats(_run_id())
            marts_step(conn, stats)
            add_to_run(conn, stats)

    @task
    def reconcile() -> None:
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import RunStats, add_to_run
        from pipeline.process import reconcile_step

        with connect() as conn:
            stats = RunStats(_run_id())
            reconcile_step(conn, stats)
            add_to_run(conn, stats)

    @task(trigger_rule="all_done", retries=0)
    def log_run() -> None:
        """Runs even if a step failed. Fails the DAG run if anything went wrong."""
        from pipeline.load.postgres import connect
        from pipeline.ops.run_log import close_run

        with connect() as conn:
            status = close_run(conn, _run_id())
        if status != "success":
            raise RuntimeError("run failed, a date was blocked or rows didn't reconcile: see ops")

    raw = load_raw(extract())
    checked = quality_checks()
    raw >> transform_staging() >> checked
    load_core(checked) >> build_marts() >> reconcile() >> log_run()


daily_ingest()
