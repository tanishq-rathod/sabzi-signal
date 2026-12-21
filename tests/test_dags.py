"""DAG integrity: the DAG files import cleanly and have the expected shape.

Airflow doesn't run on Windows, so this runs inside the Airflow container:
    docker compose run --rm --no-deps -v ./tests:/opt/sabzi/tests -v ./dags:/opt/sabzi/dags \
        airflow-scheduler \
        bash -c "pip install -q pytest && cd /opt/sabzi && python -m pytest tests/test_dags.py"
Elsewhere (no Airflow installed) it is skipped.
"""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS = Path(__file__).parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS))


def test_both_dags_load_without_errors(dagbag):
    # Checking the DAG ids too: an empty or wrong folder would have no import errors either.
    assert set(dagbag.dag_ids) == {"daily_ingest", "historical_backfill"}
    assert dagbag.import_errors == {}


def test_daily_ingest_order(dagbag):
    dag = dagbag.get_dag("daily_ingest")
    order = [
        "extract",
        "load_raw",
        "transform_staging",
        "quality_checks",
        "load_core",
        "build_marts",
        "reconcile",
        "log_run",
    ]
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids
    assert dag.get_task("log_run").trigger_rule == "all_done"
    assert dag.catchup is False


def test_historical_backfill_is_manual_and_one_chunk_at_a_time(dagbag):
    dag = dagbag.get_dag("historical_backfill")
    assert type(dag.timetable).__name__ == "NullTimetable"  # no schedule: manual only
    assert dag.get_task("fetch_chunk").max_active_tis_per_dagrun == 1
    assert dag.get_task("process").trigger_rule == "all_done"
    assert set(dag.params.keys()) == {"start_date", "end_date"}
