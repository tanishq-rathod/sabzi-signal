# sabzi-signal

A data pipeline for daily wholesale prices of tomato, onion, potato, green
chilli and garlic in Indian mandis, using open data from data.gov.in. I built
it to answer two questions: how different is the price of the same vegetable
from one market to another on the same day, and when do prices spike?

Python, pandas, PostgreSQL, SQL, Airflow 3, Docker Compose, pytest, GitHub Actions.

## Why the data needed a pipeline

- The daily API only shows today, so it has to be saved every day.
- Past data comes from a second API with different column names and prices
  sometimes stored as text.
- Paging through the API silently drops rows (about 1 in 18 in my test).
- The commodity filter matches words: "Green Chilli" also returns Green Peas.
- Some prices are wrong: Rs 0.01 placeholders, per-kg prices typed as
  per-quintal, and one market giving two prices for the same day.

## Architecture

```mermaid
flowchart LR
    D["Daily API<br/>(today only)"] --> DI["Airflow: daily_ingest<br/>18:30 and 23:30 IST"]
    H["History API"] --> HB["Airflow: historical_backfill"]
    DI --> F[("data/raw<br/>JSON, one folder per run")]
    HB --> F
    F --> RAW[("raw")] --> STG[("staging")] --> Q{"quality<br/>checks"}
    Q -- "day passes" --> CORE[("core<br/>star schema")] --> MARTS[("marts")]
    Q -.-> OPS[("ops: runs, checks,<br/>reconciliation")]
    MARTS --> NB["findings notebook"]
```

## What the pipeline does

- Collects each commodity in requests small enough to never need paging,
  and checks every response against the API's total. Retries with backoff;
  raw files are saved per run and never overwritten.
- Loads four PostgreSQL layers: raw (records as received), staging
  (cleaned), core (a star schema) and marts (tables for the analysis).
- Cleans every row into one of four buckets (out of scope, duplicate,
  rejected with a reason, or clean) that always add up to the input.
- Checks quality: bad rows are set aside, but a day is blocked from core
  if more than 5% of its rows are bad. Implausible prices are flagged and kept
  out of the analysis.
- Reconciles every date from API to raw to staging to core, by row count
  and sum of prices. Any gap fails the run.
- Runs safely again: every step is idempotent and each date is rewritten
  under a lock, so reruns never duplicate data.

It currently holds 2 years of history (Dec 2024 to Dec 2026): 2,076,865 rows
over 730 days, with no day blocked and every reconciliation check passing.

## Findings

From [analysis/findings.ipynb](analysis/findings.ipynb), using wholesale
modal prices in Rs per kg.

Markets are far apart on the same day. The dearest 10% of markets
typically charge about 3 times what the cheapest 10% charge for tomato, onion
and green chilli, and 3.5 times for garlic. Potato is the widest at 5.6 times,
and its gap grew from about 4 times in mid-2025 to 6 to 7 times in 2026.

![Price gap between markets](docs/images/market_spread.png)

Tomato spikes the most. A spike week is one more than 30% above the median
of the previous 8 weeks. Of 39 spike weeks in two years, 20 were tomato
(Jun to Aug 2025 it went from Rs 12 to Rs 40 a kilo). Onion had the biggest
single climb, from Rs 28 to Rs 48 a kilo in Aug to Sep 2026.

![Weekly prices and spikes](docs/images/weekly_prices_spikes.png)

The cheap and expensive states stay the same. Madhya Pradesh is among the
three cheapest states for four of the five vegetables, usually 40 to 50% below
the national median. The north-eastern states, Kerala and Tamil Nadu are the
most expensive.

![State price levels](docs/images/state_price_levels.png)

## Key decisions

More in [docs/decisions.md](docs/decisions.md).

- No Spark, dbt or cloud warehouse. About 2 million rows fit easily in one
  PostgreSQL.
- Never page the API; split requests and check every response's total.
- Quarantine bad rows, block bad days, instead of letting one bad row stop
  a whole day.
- Indexes measured with EXPLAIN ANALYZE: the market index made a query 69x
  faster; the commodity index helps a one-month query but slows a one-year
  query, because an index only pays off on selective queries.

## Problems I found and fixed

Each is written up with how I found it, the cause and the fix:

- [The API never answers Python's default User-Agent](docs/incidents/2026-12-22-api-hangs-on-default-user-agent.md)
- [Paging through the API silently loses rows](docs/incidents/2026-12-22-paging-silently-loses-rows.md)
- [The commodity filter matches words, not names](docs/incidents/2026-12-22-commodity-filter-matches-words.md)
- [Some markets report placeholder or per-kg prices](docs/incidents/2026-12-22-placeholder-and-per-kg-prices.md)
- [One bad row blocked whole days of history](docs/incidents/2026-12-22-strict-checks-blocked-history.md)
- [Two pipeline runs clashed on the same date](docs/incidents/2026-12-22-concurrent-runs-same-date.md)

## How to run

Needs Docker Desktop, Python 3.11+ and a free data.gov.in API key.

```
copy .env.example .env          # add your API key and passwords
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
docker compose up -d            # PostgreSQL, and Airflow at http://localhost:8080
.venv\Scripts\python.exe -m scripts.backfill_history     # load 2 years of history
.venv\Scripts\python.exe -m pytest                       # about 90 tests
```

CI runs ruff and all tests against PostgreSQL on every push.

## Limitations

- Wholesale mandi prices, not retail.
- Some markets appear under more than one name and aren't merged yet.
- The thresholds (30% for a spike, 5% to block a day) are judgment calls.
- Runs on one laptop; a cloud server and failure alerts would be next.
