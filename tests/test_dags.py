"""DAG integrity: the DAG files import cleanly and have the expected shape.

Airflow doesn't run on Windows, so this runs inside the Airflow container:
    docker compose run --rm --no-deps -v ./tests:/opt/sabzi/tests airflow-scheduler \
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


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_daily_ingest_order(dagbag):
    dag = dagbag.get_dag("daily_ingest")
    order = ["extract", "load_raw", "transform_staging", "quality_checks", "load_core", "log_run"]
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids
    assert dag.get_task("log_run").trigger_rule == "all_done"
    assert dag.catchup is False
