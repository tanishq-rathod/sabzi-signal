"""Build staging tables from raw, one (source, date) at a time."""

from __future__ import annotations

import datetime as dt

import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from pipeline.load.locks import lock_date
from pipeline.transform.clean import clean_records

PRICE_COLUMNS = [
    "source",
    "run_id",
    "arrival_date",
    "state",
    "state_raw",
    "district",
    "market",
    "commodity",
    "variety",
    "grade",
    "min_price",
    "max_price",
    "modal_price",
    "modal_price_per_kg",
]


def newest_complete_run(conn: psycopg.Connection, source: str, day: dt.date) -> str | None:
    """The latest run for that date whose collector checks all passed.

    The feed is collected several times a day; the newest complete run has the most
    up-to-date prices. Incomplete or failed runs are never used.
    """
    row = conn.execute(
        """
        select run_id from raw.runs
        where source = %s and partition_date = %s and status = 'complete'
        order by run_id desc limit 1
        """,
        (source, day),
    ).fetchone()
    return row[0] if row else None


def _plain(df: pd.DataFrame) -> list[tuple]:
    """Rows as plain Python values (no numpy types, None instead of NA)."""
    return list(df.astype(object).where(df.notna(), None).itertuples(index=False, name=None))


def build_date(conn: psycopg.Connection, source: str, day: dt.date) -> dict | None:
    """Rebuild staging for one source and date. Returns the counts, or None if no run.

    Delete-then-insert inside one transaction: rebuilding never duplicates rows,
    and if anything fails the previous rows for that date stay as they were.
    """
    run_id = newest_complete_run(conn, source, day)
    if run_id is None:
        return None
    records = [
        row[0]
        for row in conn.execute(
            "select record from raw.api_records where _source = %s and _run_id = %s order by id",
            (source, run_id),
        )
    ]
    result = clean_records(records, source, run_id)
    other_dates = set(result.clean["arrival_date"]) - {day}
    if other_dates:
        raise ValueError(f"run {run_id} for {day} has rows dated {sorted(other_dates)}")

    with conn.transaction():
        lock_date(conn, "staging", source, day)  # another run on this date waits here
        for table in ("staging.prices", "staging.rejected_rows", "staging.builds"):
            conn.execute(
                f"delete from {table} where source = %s and arrival_date = %s", (source, day)
            )

        copy_sql = f"copy staging.prices ({', '.join(PRICE_COLUMNS)}) from stdin"
        with conn.cursor() as cur, cur.copy(copy_sql) as copy:
            for row in _plain(result.clean[PRICE_COLUMNS]):
                copy.write_row(row)

        # Keep each rejected row's values (as JSON) next to the reason it was rejected.
        rejected_rows = []
        for row in result.rejected.astype(object).to_dict("records"):
            reason = row.pop("reject_reason")
            values = {k: (None if pd.isna(v) else v) for k, v in row.items()}
            rejected_rows.append((source, run_id, day, reason, Jsonb(values)))
        with conn.cursor() as cur:
            cur.executemany(
                """
                insert into staging.rejected_rows
                    (source, run_id, arrival_date, reject_reason, row_values)
                values (%s, %s, %s, %s, %s)
                """,
                rejected_rows,
            )

        c = result.counts
        conn.execute(
            """
            insert into staging.builds
                (source, arrival_date, run_id, input, out_of_scope, duplicates, rejected, clean)
            values (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                source,
                day,
                run_id,
                c["input"],
                c["out_of_scope"],
                c["duplicates"],
                c["rejected"],
                c["clean"],
            ),
        )
    return {"run_id": run_id, **result.counts, "unmapped_states": result.unmapped_states}


def dates_needing_build(conn: psycopg.Connection, source: str) -> list[dt.date]:
    """Dates whose newest complete run isn't the one staging was last built from."""
    rows = conn.execute(
        """
        select r.partition_date
        from raw.runs r
        left join staging.builds b
               on b.source = r.source and b.arrival_date = r.partition_date
        where r.source = %s and r.status = 'complete'
        group by r.partition_date, b.run_id
        having max(r.run_id) is distinct from b.run_id
        order by r.partition_date
        """,
        (source,),
    ).fetchall()
    return [row[0] for row in rows]


def build_changed_dates(conn: psycopg.Connection, source: str) -> dict[dt.date, dict]:
    """Incremental: rebuild only the dates that have a newer complete run."""
    return {day: build_date(conn, source, day) for day in dates_needing_build(conn, source)}
