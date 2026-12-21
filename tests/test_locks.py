"""Two pipeline runs on the same date must not clash (real PostgreSQL, see conftest)."""

from __future__ import annotations

import datetime as dt
import threading

from conftest import TEST_DB

from pipeline.load.locks import lock_date
from pipeline.load.postgres import connect, load_run
from pipeline.transform.staging import build_date

DAY = dt.date(2026, 12, 21)
TRY_LOCK = "select pg_try_advisory_xact_lock(hashtextextended(%s, 0))"
KEY = "staging:daily_api:2026-12-21"


def test_a_second_run_has_to_wait_for_the_lock(db):
    other = connect(TEST_DB)
    try:
        with db.transaction():
            lock_date(db, "staging", "daily_api", DAY)
            with other.transaction():
                assert other.execute(TRY_LOCK, (KEY,)).fetchone()[0] is False
        # The first transaction ended, so the lock is free again.
        with other.transaction():
            assert other.execute(TRY_LOCK, (KEY,)).fetchone()[0] is True
    finally:
        other.close()


def test_two_runs_rebuilding_the_same_date_at_once(db, make_run):
    load_run(db, make_run("R1"))
    errors: list[Exception] = []

    def rebuild_repeatedly():
        conn = connect(TEST_DB)
        try:
            for _ in range(10):
                build_date(conn, "daily_api", DAY)
        except Exception as exc:  # collected and asserted on below
            errors.append(exc)
        finally:
            conn.close()

    threads = [threading.Thread(target=rebuild_repeatedly) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert db.execute("select count(*) from staging.prices").fetchone()[0] == 3
