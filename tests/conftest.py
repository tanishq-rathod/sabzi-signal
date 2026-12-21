"""Shared test helpers.

`db` gives a real PostgreSQL connection to a throwaway database `sabzi_test`,
created for each test and dropped afterwards. Tests using it are skipped if
PostgreSQL isn't running.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import psycopg
import pytest

from pipeline.load.postgres import apply_ddl, connect

FIXTURES = Path(__file__).parent / "fixtures"
TEST_DB = "sabzi_test"


def fixture_records(name: str = "daily_page.json") -> list[dict]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))["records"]


@pytest.fixture
def db():
    try:
        admin = connect("postgres")
    except (psycopg.OperationalError, SystemExit):
        if os.environ.get("CI"):
            # On CI a skipped database test would look like a pass, so fail instead.
            pytest.fail("PostgreSQL is not reachable in CI")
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


@pytest.fixture
def make_run(tmp_path):
    """Write a run folder the way the collector does. Returns its path."""

    def _make(
        run_id: str,
        records: list[dict] | None = None,
        status: str = "complete",
        rows_saved: int | None = None,
        day: str = "2026-12-21",
        manifest: bool = True,
    ) -> Path:
        records = fixture_records() if records is None else records
        run_dir = tmp_path / "source=daily" / f"date={day}" / f"run={run_id}"
        run_dir.mkdir(parents=True)
        page = {"status": "ok", "total": len(records), "count": len(records), "records": records}
        params = {"filters[commodity]": "Tomato", "limit": 1000}
        (run_dir / "Tomato.json").write_text(json.dumps([{"params": params, "response": page}]))
        if manifest:
            body = {
                "run_id": run_id,
                "source": "daily_api",
                "status": status,
                "rows_saved": len(records) if rows_saved is None else rows_saved,
            }
            (run_dir / "manifest.json").write_text(json.dumps(body))
        return run_dir

    return _make
