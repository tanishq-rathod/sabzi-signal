# Decisions

Short notes on choices I made and why.

## Scope is kept small on purpose
Five commodities, two years of history, two marts, a handful of quality checks.
I'd rather build fewer things that I can explain properly than many that I
can't. I dropped an earlier idea of measuring which states "lead" price rises,
because doing that properly is a statistics problem, not a data engineering one.

## No Spark, dbt, BigQuery, Kafka or FastAPI
The data is small. The daily feed for my five commodities is about 3,800 rows a
day, and two years of history comes to under 3 million rows. One PostgreSQL
database on a laptop handles that easily.
- **Spark**: built for data that doesn't fit on one machine. This does.
- **dbt**: useful with many models and a team. A few plain SQL files are enough here.
- **BigQuery / cloud warehouse**: costs money and adds accounts and setup for no gain at this size.
- **Kafka**: for continuous streams. The source updates a few times a day and I read it in batches.
- **FastAPI**: nobody needs to query this through an API; SQL and a notebook are enough.

## No paging through the API
Offset paging lost about 1 in 18 rows (see
`incidents/2026-12-22-paging-silently-loses-rows.md`). Each request is kept to
one page instead: one request per commodity, split by state when a commodity
has more than 1000 rows. Every response is checked against the `total` the API
reports.

## Raw files are never overwritten
Each collector run writes its own folder (`run=<timestamp>`). If the source
changes during the day, I keep both versions, and later steps can always be
rebuilt from raw. `manifest.json` is written last, so a folder without one is a
run that didn't finish.

## Raw records are stored as JSON
`raw.api_records` keeps each record as `jsonb`, exactly as the API sent it,
instead of typed columns. If the API adds, renames or garbles a column, loading
still works and only the cleaning step has to change. The cost is space: about
470 bytes per row, so roughly 1–1.5 GB for two years of history.

## Loading is all-or-nothing per run, and safe to repeat
Each run folder is loaded in one transaction: the `raw.runs` row and all its
records, or nothing. The record count must match the run's manifest, or the
whole run is rolled back. Runs already in `raw.runs` are skipped, so running
the loader twice never creates duplicates. Folders without a manifest (still
being written, or crashed) are skipped and reported. Bulk inserts use COPY.

## Database tests use a real PostgreSQL
Faking a database would test my fake, not the SQL. The loader tests create a
throwaway `sabzi_test` database on the local server and drop it afterwards.

## Staging uses the newest complete run for each date
The collector runs more than once a day. For each date, staging is built from
the newest run whose checks all passed, because it has the latest prices.
Incomplete and failed runs are never used. A date is rebuilt by deleting its
staging rows and inserting the new ones in one transaction, so reruns never
duplicate rows, and a failure leaves the previous version in place. Only dates
with a newer complete run are rebuilt.

## Staging doesn't fix implausible prices
Some rows are well formed but clearly wrong (Rs 0.01 per quintal). Staging
keeps them as they are. Deciding that a price is implausible is a quality
check (Stage 5), not a formatting step, and "correcting" prices would hide the
problem.

## Duplicates are judged after state names are mapped
"Kerala" and "Keralam" for the same market and day are one report. Mapping
state names before checking duplicates, and comparing parsed prices ("1000"
and 1000 are equal), stops these from being counted as conflicts or reaching
staging twice.

## A small star schema in core
One fact table (`fact_daily_price`) and three dimensions: date, market and
commodity. Variety and grade stay as plain columns on the fact table instead of
getting their own dimensions: they're just labels, and a separate table would
add joins without adding anything. `date_id` is an integer like 20261221, which
is readable and sorts correctly. The fact table has indexes on
(commodity, date) and (market, date), the two ways the marts read it; the
primary key already starts with the date. Facts for a source and date are
replaced with delete-then-insert, like staging.

## Index timings: an index helps selective queries only
Measured with `scripts/measure_indexes.py` on 2,079,493 fact rows (22 Dec
2026): EXPLAIN ANALYZE, median of 5 runs, each index dropped inside a
transaction that's rolled back.

| Query | Without index | With index | Speed-up |
|---|---|---|---|
| One commodity, one year (about 12% of rows) | 261.0 ms | 317.9 ms | 0.8x (slower) |
| One commodity, one month (about 1% of rows) | 16.8 ms | 8.5 ms | 2.0x |
| One market, all dates | 72.8 ms | 1.1 ms | 69.1x |

The market index is a clear win. The commodity-and-date index helps narrow
queries (a month) but makes the year-long query slower: reading 12% of the
table through an index costs more than one straight pass, and Postgres still
chose the index. I kept both indexes, because the queries people run against
this data (one market, one commodity over a few weeks) are the selective kind;
the marts rebuild reads whole weeks for every commodity either way.

## Quality checks: bad rows are quarantined, bad days are blocked
A few bad rows are normal in this data (about 2 a day in the history: a zero
price, or min > modal). Cleaning rejects those rows with a reason and keeps
them in `staging.rejected_rows`. A day is blocked from core only when the
problem is with the whole day: more than 5% of its rows rejected, a date in the
future, or a bad row that somehow got past cleaning (the row-level critical
checks are a safety net that should always pass). A blocked day is checked
again on every run. Warnings (a price outside a wide range, an unusual row
count) are recorded and the run carries on. My first version blocked a day for
any single bad row, which kept almost all the history out; see
`incidents/2026-12-22-strict-checks-blocked-history.md`.
- No separate "no duplicate keys" check: the staging primary key already makes
  duplicates impossible.
- The row-count check compares with the same weekday in the last 4 weeks, not a
  plain 7-day average, because Sundays normally have about half the rows.
- "Today" is taken in Indian time, because the database clock runs in UTC and
  the data is dated in IST. Between midnight and 5:30 am IST the UTC date is
  still yesterday.

## Locks: two runs never rewrite the same date at once
Delete-then-insert is safe to repeat, but not safe to run twice at the same
time. Each transaction that rewrites a date takes a PostgreSQL advisory lock for
that layer, source and date, so a second run waits for the first. See
`incidents/2026-12-22-concurrent-runs-same-date.md`.

## Airflow with the LocalExecutor
Airflow's official compose file uses the CeleryExecutor (Redis plus worker
containers), which is built for spreading tasks over several machines. On one
laptop the LocalExecutor runs tasks as processes of the scheduler: fewer
containers, less memory, and nothing extra to explain. There's no triggerer
either, because no task here is deferrable. Airflow keeps its own metadata in a
separate Postgres (`airflow-db`), so its tables never mix with the warehouse.

Each DAG task is a thin wrapper around a function in `pipeline/process.py`, so
the logic is tested without Airflow, and `scripts/run_pipeline.py` can run the
same steps without it. The pipeline code is imported inside the tasks, so the
DAG processor can parse the file quickly.

## Conflicting prices: reject both rows
Sometimes a market reports two different prices for the same commodity,
variety, grade and day. I can't tell which one is right, so cleaning rejects
both with the reason "different prices for the same key" and counts them,
instead of guessing. On 18 Dec 2026 this was 50 of about 2,700 history rows
(25 pairs), and none in the daily feed.

## Every row is accounted for
Cleaning puts each input row in exactly one bucket: out of scope (another
commodity the API filter matched), duplicate (same key and same prices),
rejected (with a reason),
or clean. The four always add up to the input, which is what the
reconciliation check will use.

## Only state names get a mapping file
State names vary (Keralam/Kerala, Chattisgarh/Chhattisgarh), and there are
only about 30, so `mappings/states.csv` maps every spelling seen. A new
spelling is kept as it is and reported. Markets (over 2,000) are only trimmed
of spaces, and commodities need no mapping because only the five exact names
in `config.py` are kept.

## Fake session and clock in tests
The client takes the HTTP session, `sleep` and the clock as arguments. Tests pass
fakes, so they never call the real API, and retry tests don't really wait
2, 4, 8 and 16 seconds.

## Reading .env by hand
It's one value. A few lines of code were simpler than adding python-dotenv.
