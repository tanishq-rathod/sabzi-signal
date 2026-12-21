# sabzi-signal

A data pipeline for daily wholesale prices of tomato, onion, potato, green
chilli and garlic in Indian mandis (agricultural markets), using open data
from data.gov.in.

The question: how far apart are prices for the same vegetable across markets
on the same day, and when do they spike?

**Status: work in progress.** Stack: Python, pandas, PostgreSQL, plain SQL,
Airflow 3, Docker Compose, pytest, GitHub Actions. I've kept the scope small on
purpose (see [docs/decisions.md](docs/decisions.md)).

## Roadmap

- [x] 0. Check what the two APIs really return
- [x] 1. Daily collector (also kept as a Windows scheduled task, as a backup)
- [x] 2a. Shared API client with tests
- [x] 2b. Raw tables in PostgreSQL and a loader
- [x] 3. Cleaning into a staging table
- [x] 4. Core tables: one fact table, three dimensions
- [x] 5. Data quality checks and a run log
- [x] 6. Airflow DAG for the daily load
- [ ] 7. Backfill the last 2 years from the history API
- [ ] 8. Two marts: weekly prices with spikes, and price spread across markets
- [ ] 9. Reconciliation: rows from the API = rows loaded + rows rejected
- [ ] 10. CI on GitHub Actions and a short findings notebook

## Stage 0: checking the data first

Before writing the pipeline I wrote `scripts/check_apis.py` to see what the two
APIs really return. It turned up a few problems that changed the plan,
including one where paging through the API silently drops about 1 in 18 rows.
Notes are in [docs/stage0_data_check.md](docs/stage0_data_check.md) and
[docs/incidents/](docs/incidents/).

## Running the check

You need Python 3.11+ and a free API key from data.gov.in (My Account → API Key).

```
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
copy .env.example .env      # then put your key in .env
.venv\Scripts\python.exe scripts\check_apis.py
```

It takes about 6 minutes and saves a report to `data/stage0/`.

## Stage 1: collecting the daily feed

The daily API only ever shows the current day, so I started saving it before
the rest of the pipeline exists. `scripts/collect_today.py` needs only
`requests`:

```
.venv\Scripts\python.exe -m scripts.collect_today
```

It fetches the commodities listed in `pipeline/config.py`, one request each,
and splits a commodity by state if it has more than 1000 rows. Because of the
paging problem found in Stage 0, it never pages with offset. It checks that
each response has exactly `total` unique rows.

Each run is saved to its own folder and never overwrites an older one:

```
data/raw/source=daily/date=2026-12-21/run=20261221T192912Z/
    Tomato.json  Onion.json  Potato.json  Green_Chilli.json  Garlic.json
    manifest.json
```

The date is the `arrival_date` in the data, not the day the script ran.
`manifest.json` is written last and records the requests, row counts and any
problems, so a folder without one is a run that didn't finish. The exit code
is 0 only if every check passed. One run takes about a minute.

## Stage 2b: loading into PostgreSQL

PostgreSQL runs in Docker (`docker-compose.yml`), on port 5433 and reachable
only from this PC. Settings are in `.env`.

```
docker compose up -d
.venv\Scripts\python.exe -m scripts.run_pipeline
```

`run_pipeline` creates the tables if needed (`sql/ddl/`) and loads every run
folder that isn't in the database yet, then runs the later stages below. Each record is stored as JSON in
`raw.api_records`, exactly as the API sent it, and each run's manifest goes in
`raw.runs`. A run is loaded in one transaction and only if its record count
matches the manifest. Running it again loads nothing new.

## Stage 3: cleaning into staging

For each date, staging is built from the newest complete run for that date.
Cleaning (`pipeline/transform/clean.py`) standardises column and state names,
parses dates and prices, keeps only the five commodities, and puts every input
row in one bucket: out of scope, duplicate, rejected (with a reason, kept in
`staging.rejected_rows`) or clean (`staging.prices`). The counts go into
`staging.builds` and always add up to the input. A date is rebuilt by
delete-then-insert in one transaction, and only when a newer complete run
exists.

The first build turned up some impossible prices (Rs 0.01 per quintal, and
prices that look like they were entered per kg). See
[docs/incidents/](docs/incidents/).

## Stages 4 and 5: core tables and quality checks

Staging is loaded into a small star schema: `core.fact_daily_price` with
`dim_date`, `dim_market` and `dim_commodity`. Before a date goes into core, the
checks in `pipeline/quality/checks.py` run on its staging rows:

| Check | Severity |
|---|---|
| Required text fields not empty | critical |
| Prices above zero | critical |
| min <= modal <= max | critical |
| Date not in the future (Indian time) | critical |
| Modal price per kg inside a plausible range per commodity | warning |
| Row count within 40% of the same weekday in the last 4 weeks | warning |

A critical failure keeps that date out of core (it's checked again on the next
run); warnings are recorded and the run carries on. Results go to
`ops.dq_results`, rows flagged by the price check to `ops.flagged_rows`, and
every run to `ops.pipeline_runs`. On the first real data, the price check
flagged exactly the placeholder and per-kg rows from the incident note.

## Stage 6: Airflow

Airflow 3.4.1 runs in Docker next to the warehouse (`docker-compose.yml`), with
the LocalExecutor: a cut-down version of Airflow's official compose file, with
no Redis or Celery workers. The `daily_ingest` DAG (`dags/daily_ingest.py`) runs
at 6:30 pm and 11:30 pm Indian time:

```
extract -> load_raw -> transform_staging -> quality_checks -> load_core -> log_run
```

Each task calls the same functions as `scripts/run_pipeline.py`. Tasks retry
twice with exponential backoff; a failing task records its error in
`ops.pipeline_runs` through a callback, and `log_run` runs even after a failure
to set the final status. The Airflow UI is at http://localhost:8080 (login in
`.env`).

```
docker compose up -d
docker compose exec airflow-scheduler airflow dags trigger daily_ingest
```

The Windows scheduled task from Stage 1 stays on as a backup collector,
because Airflow only runs while Docker is running and a missed day of the daily
feed can't be fetched again. Extra runs are harmless: each gets its own raw
folder, and staging uses the newest complete one.

## Tests

The API client (`pipeline/extract/datagov_client.py`) is tested without calling
the real API: a fake session returns responses saved from real calls
(`tests/fixtures/`), including broken ones. The loader tests use a real
PostgreSQL: they create a throwaway `sabzi_test` database and are skipped if
PostgreSQL isn't running.

```
.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.venv\Scripts\python.exe -m pytest
.venv\Scripts\ruff.exe check .
```

## Data

- Current Daily Price of Various Commodities from Various Markets (Mandi)
- Variety-wise Daily Market Prices Data of Commodity

Both are from data.gov.in under the Government Open Data License - India.
