# sabzi-signal

A data pipeline for daily wholesale prices of tomato, onion, potato, green
chilli and garlic in Indian mandis (agricultural markets), built on open data
from data.gov.in.

**Stack:** Python, pandas, PostgreSQL, plain SQL, Airflow 3, Docker Compose,
pytest, ruff, GitHub Actions.

## The question

How far apart are prices for the same vegetable across markets on the same
day, and when do they spike?

Tomato and onion prices in India jump sharply every year or two, and the
government even runs a scheme for them (Operation Greens, "TOP"). Where you
sell matters too: a farmer near one mandi can get a very different price from
one near another.

## Why the published data can't answer it directly

data.gov.in publishes the prices, but not in a form you can analyse straight
away:

- **The daily API only shows today.** Yesterday is gone unless you saved it.
- **The history API is a different dataset**, with different column names
  (`min_price` vs `Min_Price`), and prices sometimes as text (`"2862"`).
- **Paging through the API silently loses rows**: about 1 in 18 in my test,
  with the row count still matching the API's total.
- **The daily API's commodity filter matches words**, so `Green Chilli` also
  returns Green Peas and Ginger(Green).
- **Names vary**: Keralam/Kerala, Chattisgarh/Chhattisgarh, Uttrakhand, and
  new states appearing in older data.
- **Some prices are wrong**: Rs 0.01 placeholders, prices entered per kg
  instead of per quintal, zero prices, and two different prices for the same
  market and day.

So the project collects the data every day, cleans it, checks it, and keeps a
record of every row from the API to the final tables.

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

PostgreSQL and Airflow run locally in Docker. More detail in
[docs/architecture.md](docs/architecture.md); every table and column is in
[docs/data_dictionary.md](docs/data_dictionary.md).

## What the pipeline does

**Ingestion.** One request per commodity, split by state when a commodity has
more than 1000 rows, so nothing is ever paged. Every response is checked
against the API's `total`. Retries with exponential backoff, a 10 s timeout, a
pause between calls, and a project User-Agent (the API ignores Python's
default one). Each run is saved to its own folder with a `manifest.json`
written last, and is never overwritten. The history backfill loads one day at
a time, in month-sized Airflow tasks, and resumes where it stopped.

**Layers.** `raw` keeps each API record as JSON, exactly as received.
`staging` holds cleaned, typed rows for each date, built from the newest
complete run. `core` is a star schema (`fact_daily_price` plus date, market
and commodity dimensions). `marts` holds weekly prices, spike weeks and
market-to-market spread. Every load is idempotent (delete-then-insert per
date, under an advisory lock), so a rerun never duplicates anything.

**Cleaning.** Standardises column and state names, parses dates and prices,
keeps the five exact commodity names, and puts every row in exactly one
bucket: out of scope, duplicate, rejected (with a reason) or clean. The
buckets always add up to the input.

**Data quality.** Bad rows are quarantined, bad days are blocked:

| Check | Severity |
|---|---|
| More than 5% of the day's rows rejected by cleaning | critical: day blocked |
| Date in the future (Indian time) | critical: day blocked |
| A zero price or min > modal getting past cleaning (a safety net) | critical: day blocked |
| Modal price per kg outside a wide plausible range | warning: row flagged, left out of the marts |
| Row count far from the same weekday in the last 4 weeks | warning |

**Reconciliation.** For every date: rows in the manifest = rows in raw = the
staging input; the staging buckets add up; staging and core match in row count
and in the sum of modal prices. Any gap fails the run.

**Monitoring.** Every run is logged in `ops.pipeline_runs`; check results,
flagged rows and reconciliation results go to `ops`. `sql/ops_report.sql`
shows the last runs, data freshness, rows per day, failed checks and the
latest reconciliation. A failing Airflow task records its error through a
callback.

### Where things stand

2 years of history (20 Dec 2024 to 19 Dec 2026) are loaded: **2,076,865
clean rows over 730 days, from about 3,550 markets, with no day blocked and
every reconciliation check passing.** (Markets are counted by state, district
and name; some are the same market spelled differently.) Cleaning rejected 26,176 rows (1.2%),
mostly pairs with two different prices for the same market and day, and the
plausibility check flagged 2,901.

## Findings

From [analysis/findings.ipynb](analysis/findings.ipynb). Prices are wholesale
modal prices in Rs per kg; rows flagged by the quality checks are left out.

### 1. Markets are far apart on the same day, and potato most of all

![Price gap between markets](docs/images/market_spread.png)

On a typical day, the dearest 10% of markets charge about **3 times** what the
cheapest 10% charge for tomato, onion and green chilli (tomato: about Rs 12
vs Rs 35 per kg), and **3.5 times** for garlic. **Potato is the widest at 5.6
times** (7.3 times or more on one day in ten), and its gap grew over the
period, from about 4 times in mid-2025 to 6 to 7 times through 2026.

### 2. Tomato spikes most often; onion had the biggest run-up

![Weekly prices and spikes](docs/images/weekly_prices_spikes.png)

A spike week here is a week whose national median is more than 30% above the
median of the 8 weeks before it. There were 39 in two years:

| Commodity | Spike weeks | When |
|---|---|---|
| Tomato | 20 | Jun–Aug 2025 (Rs 12 → Rs 40/kg), Nov–Dec 2025 (peak 91% above baseline), Apr–May 2026 |
| Onion | 8 | Jul 2026, and late Aug–Sep 2026 (Rs 28 → Rs 48/kg) |
| Garlic | 6 | Dec 2025–Jan 2026, and one week in Jul 2026 |
| Green chilli | 4 | Jul 2025 |
| Potato | 1 | one week in Mar 2026 |

### 3. Where it's cheap and where it's dear is consistent

![State price levels](docs/images/state_price_levels.png)

Compared week by week with the national median, **Madhya Pradesh is among the
three cheapest states for tomato, onion, green chilli and garlic** (about 40–50%
below). The dearest are the north-eastern states (Nagaland, Meghalaya, Tripura,
Manipur) and, for onion and potato, Kerala and Tamil Nadu: potato in Tamil Nadu
is typically about 3 times the national median.

### 4. Seasonality: only tomato repeated

![Seasonality](docs/images/seasonality.png)

Tomato was cheapest in February–April in both years. For the others, the two
years looked different (onion drifted down through mid-2025 but climbed to more
than twice its usual level in September 2026; garlic was expensive in early
2025 and again through late 2026), so two years of data can't confirm a
seasonal cycle for them.

## Design decisions

Short reasons for each choice are in [docs/decisions.md](docs/decisions.md),
including:

- **No Spark, dbt, BigQuery, Kafka or FastAPI.** About 2 million rows fit
  easily in one PostgreSQL on a laptop.
- **Never page the API**; split requests so each fits in one page, and check
  every response against its total.
- **Raw is never overwritten**; everything else can be rebuilt from it
  (`scripts/run_pipeline.py --rebuild`).
- **Quarantine bad rows, block bad days**, rather than letting one bad row
  stop a whole day.
- **Airflow with the LocalExecutor**: one laptop doesn't need Celery workers.
- **Index timings**, measured with EXPLAIN ANALYZE: the market index made a
  query 69x faster; the commodity index helps a one-month query (2x) but slows
  a one-year query that reads 12% of the table.

## Incidents

Real problems found along the way, each written up with how it was found, the
cause and the fix ([docs/incidents/](docs/incidents/)):

- [The API never answers Python's default User-Agent](docs/incidents/2026-12-22-api-hangs-on-default-user-agent.md)
- [Paging through the API silently loses rows](docs/incidents/2026-12-22-paging-silently-loses-rows.md)
- [The commodity filter matches words, not names](docs/incidents/2026-12-22-commodity-filter-matches-words.md)
- [Some markets report placeholder or per-kg prices](docs/incidents/2026-12-22-placeholder-and-per-kg-prices.md)
- [One bad row blocked whole days of history](docs/incidents/2026-12-22-strict-checks-blocked-history.md)
- [Two pipeline runs clashed on the same date](docs/incidents/2026-12-22-concurrent-runs-same-date.md)

The first look at the APIs is in [docs/stage0_data_check.md](docs/stage0_data_check.md).

## How to run

You need Docker Desktop, Python 3.11+ and a free API key from data.gov.in
(My Account → Generate API Key).

```
copy .env.example .env          # put your API key in it, and choose the passwords
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
docker compose up -d            # PostgreSQL, plus Airflow at http://localhost:8080
```

Then either let Airflow run `daily_ingest` on its schedule, or run the steps
yourself:

```
.venv\Scripts\python.exe -m scripts.collect_today        # save today's feed
.venv\Scripts\python.exe -m scripts.backfill_history     # the last 2 years (hours)
.venv\Scripts\python.exe -m scripts.run_pipeline         # raw -> staging -> checks -> core -> marts
docker exec -i sabzi-warehouse psql -U sabzi -d sabzi < sql/ops_report.sql
```

Findings notebook: `pip install -r requirements-analysis.txt`, then
`jupyter nbconvert --to notebook --execute --inplace analysis/findings.ipynb`.

### Tests and CI

```
.venv\Scripts\python.exe -m pytest
.venv\Scripts\ruff.exe check .
```

About 90 tests. The API client is tested with a fake session and clock and
responses saved from real calls, including broken ones. The database tests,
including an end-to-end test of one messy day, run against a throwaway
PostgreSQL database. GitHub Actions runs ruff and the tests against a
PostgreSQL service container on every push, and checks that both DAGs load in
the project's Airflow image.

## Limitations and next steps

- **Wholesale, not retail.** These are mandi prices, not what shoppers pay.
- **Markets report unevenly.** Some skip days, and the same market can appear
  under several names (Delhi's Azadpur shows up as "Azadpur", "APMC Azadpur"
  and "Azadpur APMC"). Market names aren't merged yet; that would need a
  market mapping file like the one for states.
- **Two years** is enough for spikes, but not to confirm seasonal patterns.
- **The thresholds are judgment calls**: 30% for a spike, 5% rejected rows to
  block a day, the plausible price ranges. They're in `pipeline/config.py` and
  `pipeline/marts.py`.
- **Daily feed vs history.** Both are loaded, and the marts prefer history,
  but the two aren't yet compared row by row for the same dates.
- **Runs on one laptop.** Airflow only runs while Docker is up (a Windows
  scheduled task collects the daily feed as a backup). Next steps would be a
  small cloud VM or managed Airflow, and alerts on failed runs.
