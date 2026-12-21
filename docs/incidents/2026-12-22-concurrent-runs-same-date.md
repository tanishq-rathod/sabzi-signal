# Two pipeline runs clashed on the same date (2026-12-22)

## What happened
Two pipeline runs were started at the same time (by mistake, while testing).
One of them failed with:

```
psycopg.errors.UniqueViolation: duplicate key value violates unique constraint "prices_pkey"
Key (source, arrival_date, ...)=(history_api, 2024-12-20, Madhya Pradesh, Ratlam, ...)
```

Nothing was corrupted: the failing transaction was rolled back completely.

## How I found it
The second run's exit code was 1 and its log ended with the error above. The
process list showed the other run still working on the same dates.

## Cause
Staging and core rebuild a date with delete-then-insert in one transaction.
That's only safe if one run at a time touches a date:

1. Run A deletes the date's rows and inserts new ones, but hasn't committed yet.
2. Run B deletes the date's rows. A's new rows aren't committed, so B can't see
   them and deletes nothing.
3. A commits. B inserts its rows and hits the primary key on A's rows.

This could also happen in normal use, not only by mistake: the
`historical_backfill` DAG's processing step and a scheduled `daily_ingest` run
can overlap (each DAG has `max_active_runs=1`, but two different DAGs can run
at once).

## Fix
- Every transaction that rewrites a date's rows first takes a PostgreSQL
  advisory lock for that layer, source and date (`pipeline/load/locks.py`), in
  staging, quality checks and core. The marts rebuild takes one lock of its
  own. A second run touching the same date waits until the first commits, then
  works on top of it.
- `tests/test_locks.py` runs two threads rebuilding the same date ten times
  each. Without the lock it failed 3 times out of 3; with it, it passes.

## Lesson
"Idempotent" (safe to rerun) isn't the same as "safe to run twice at the same
time". Delete-then-insert needs a lock once more than one job can reach the
same rows.
