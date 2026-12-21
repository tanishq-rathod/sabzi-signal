# sabzi-signal

A data pipeline for daily wholesale prices of tomato, onion, potato, green
chilli and garlic in Indian mandis (agricultural markets), using open data
from data.gov.in.

The question: when these prices spike, which states and markets move first,
and how far apart are prices across markets on the same day?

**Status: work in progress.** I'm building it in stages. Done so far:
Stage 0 (checking the source APIs) and Stage 1 (a daily collector).

Planned stack: Python, pandas, PostgreSQL, plain SQL transforms, Airflow 3,
Docker Compose, pytest, GitHub Actions.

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

## Tests

The API client (`pipeline/extract/datagov_client.py`) is tested without calling
the real API: a fake session returns responses saved from real calls
(`tests/fixtures/`), including broken ones.

```
.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.venv\Scripts\python.exe -m pytest
.venv\Scripts\ruff.exe check .
```

## Data

- Current Daily Price of Various Commodities from Various Markets (Mandi)
- Variety-wise Daily Market Prices Data of Commodity

Both are from data.gov.in under the Government Open Data License - India.
