# sabzi-signal

I wanted to know two things about vegetable prices in India: how different the
price of the same vegetable is from one mandi to another on the same day, and
when prices jump. This repo is the pipeline I built to answer that, using
government open data for tomato, onion, potato, green chilli and garlic.

It's mostly a data engineering project. The analysis at the end is short; most
of the work went into getting the data in reliably and being able to prove
nothing got lost on the way.

Built with Python, pandas, PostgreSQL, plain SQL, Airflow 3 and Docker Compose,
tested with pytest and checked by GitHub Actions.

## Why I couldn't just download the data

The prices are on data.gov.in, but I hit problems almost straight away:

- The daily API only ever shows today. If you don't save it, yesterday is gone.
- Past data comes from a second API with different column names (`min_price`
  in one, `Min_Price` in the other), and its prices are sometimes text, like
  `"2862"`.
- Paging through results quietly drops rows. In my test I got the right number
  of rows back, but about 1 in 18 were repeats, so the same number of real rows
  were missing.
- The daily API's commodity filter matches words, not names. Asking for Green
  Chilli also gives you Green Peas and Ginger(Green).
- State names change: Keralam and Kerala, Chattisgarh and Chhattisgarh, and
  older data even has Uttrakhand.
- Some prices are just wrong, like Rs 0.01 placeholders, prices typed per kg
  instead of per quintal, zero prices, or one market reporting two different
  prices on the same day.

So the pipeline saves the data every day, cleans it, checks it, and keeps
count of every row from the API through to the final tables.

## How it fits together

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

PostgreSQL and Airflow both run in Docker on my laptop.
[docs/architecture.md](docs/architecture.md) goes through it step by step, and
[docs/data_dictionary.md](docs/data_dictionary.md) lists every table and column.

## What the pipeline does

I never page through the API. Each request asks for one commodity, and if
that's more than 1000 rows (the API's page size) I ask again state by state
instead. Every response gets checked against the total the API says it has.
Requests have a timeout, retries with backoff and a short pause in between,
and they send a User-Agent with the project's name, because the API simply
doesn't answer Python's default one. Each collection run is saved in its own
folder and never overwritten, with a `manifest.json` written last, so a folder
without one is a run that didn't finish.

From there the data goes through four layers in PostgreSQL:

- `raw` keeps every API record as JSON, exactly as it came.
- `staging` has the cleaned rows for each date, taken from the newest complete
  run for that date.
- `core` is a small star schema: `fact_daily_price` with date, market and
  commodity dimensions.
- `marts` has the tables the analysis reads: weekly prices, spike weeks and the
  spread between markets.

Cleaning puts every incoming row into one of four buckets: out of scope (some
other commodity), duplicate, rejected (with the reason), or clean. The four
always add up to what came in, which is what lets me prove later that nothing
went missing.

For quality checks, my rule is that a bad row gets set aside but a bad day gets
stopped. A day doesn't load into core if more than 5% of its rows were
rejected, if it's dated in the future, or if a bad price somehow got past
cleaning. Prices that are possible but very unlikely (outside a wide range per
vegetable) are flagged and kept out of the analysis, and an unusual number of
rows compared with the same weekday in recent weeks just raises a warning.

Then reconciliation checks, for every single date, that the rows in the
manifest, in raw, in staging and in core all match up, including the sum of
the prices between staging and core. If anything is off, the run fails.

Every run is logged in the `ops` schema along with its check results, and
`sql/ops_report.sql` shows the recent runs, how fresh the data is, rows per
day, failed checks and the last reconciliation. Every step is safe to rerun:
dates are rewritten as a whole under a lock, so running something twice never
duplicates anything.

Right now it holds two years of history, from 20 Dec 2024 to 19 Dec 2026:
2,076,865 clean rows over 730 days from about 3,550 markets, with no day
blocked and every reconciliation check passing. (That market count is by
state, district and name, so a few are the same market spelled differently.)
Cleaning rejected 26,176 rows, about 1.2%, mostly cases of one market giving
two different prices for the same day, and 2,901 rows were flagged as
implausible.

## What the data shows

All of this comes from [analysis/findings.ipynb](analysis/findings.ipynb).
Prices are wholesale modal prices in rupees per kg, with the flagged rows left
out.

### Markets are far apart, potato most of all

![Price gap between markets](docs/images/market_spread.png)

On a typical day the dearest 10% of markets charge about three times what the
cheapest 10% charge for tomato, onion and green chilli. For tomato that's
roughly Rs 12 against Rs 35 a kilo. Garlic is about 3.5 times. Potato is the
widest by a long way, at 5.6 times on a typical day and 7.3 times or more on one
day in ten, and its gap kept widening: around 4 times in mid-2025, 6 to 7 times
through 2026.

### Tomato spikes the most, onion had the biggest climb

![Weekly prices and spikes](docs/images/weekly_prices_spikes.png)

I counted a week as a spike if the national median was more than 30% above the
median of the 8 weeks before it. That happened 39 times in two years:

| Vegetable | Spike weeks | When |
|---|---|---|
| Tomato | 20 | Jun to Aug 2025 (Rs 12 up to Rs 40 a kilo), Nov to Dec 2025 (peaking 91% above normal), Apr to May 2026 |
| Onion | 8 | Jul 2026, then late Aug to Sep 2026 (Rs 28 up to Rs 48 a kilo) |
| Garlic | 6 | Dec 2025 to Jan 2026, plus one week in Jul 2026 |
| Green chilli | 4 | Jul 2025 |
| Potato | 1 | one week in Mar 2026 |

### The cheap and expensive states don't change much

![State price levels](docs/images/state_price_levels.png)

Comparing each state with the national median week by week, Madhya Pradesh is
among the three cheapest for tomato, onion, green chilli and garlic, usually
40 to 50% below. The most expensive are the north-eastern states (Nagaland,
Meghalaya, Tripura, Manipur), plus Kerala and Tamil Nadu for onion and potato.
Potato in Tamil Nadu typically costs about three times the national median.

### Seasons: only tomato repeated

![Seasonality](docs/images/seasonality.png)

Tomato was cheapest from February to April in both years. The others didn't
repeat: onion slid down through mid-2025 but went to more than twice its usual
price in September 2026, and garlic was expensive in early 2025 and again late
in 2026. With only two years I can't call those seasonal patterns.

## Decisions

I wrote down the reasoning behind each choice in
[docs/decisions.md](docs/decisions.md). The ones people usually ask about:

- No Spark, dbt, BigQuery, Kafka or FastAPI. About 2 million rows is easy for
  one PostgreSQL on a laptop, so those would only add things to run and
  explain.
- Raw files are never overwritten, and everything after them can be rebuilt
  (`scripts/run_pipeline.py --rebuild`).
- Airflow runs with the LocalExecutor, since there's only one machine and no
  need for Celery workers.
- I timed the indexes with EXPLAIN ANALYZE. The market index made a one-market
  query 69 times faster. The commodity index helped a one-month query (about
  twice as fast) but actually slowed down a one-year query that reads 12% of
  the table, which was a good reminder that an index only pays off when a query
  is selective.

## Things that went wrong

Some of the most useful parts of this project were problems I didn't expect.
I wrote each one up with how I noticed it, what caused it and how I fixed it:

- [The API never answers Python's default User-Agent](docs/incidents/2026-12-22-api-hangs-on-default-user-agent.md)
- [Paging through the API silently loses rows](docs/incidents/2026-12-22-paging-silently-loses-rows.md)
- [The commodity filter matches words, not names](docs/incidents/2026-12-22-commodity-filter-matches-words.md)
- [Some markets report placeholder or per-kg prices](docs/incidents/2026-12-22-placeholder-and-per-kg-prices.md)
- [One bad row blocked whole days of history](docs/incidents/2026-12-22-strict-checks-blocked-history.md)
- [Two pipeline runs clashed on the same date](docs/incidents/2026-12-22-concurrent-runs-same-date.md)

My first look at both APIs, before writing any pipeline code, is in
[docs/stage0_data_check.md](docs/stage0_data_check.md).

## Running it yourself

You'll need Docker Desktop, Python 3.11 or newer, and a free API key from
data.gov.in (under My Account, Generate API Key).

```
copy .env.example .env          # add your API key and pick the passwords
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
docker compose up -d            # starts PostgreSQL, and Airflow at http://localhost:8080
```

Airflow will then run `daily_ingest` on its schedule. To run the steps by hand:

```
.venv\Scripts\python.exe -m scripts.collect_today        # save today's feed
.venv\Scripts\python.exe -m scripts.backfill_history     # the last 2 years (takes hours)
.venv\Scripts\python.exe -m scripts.run_pipeline         # raw -> staging -> checks -> core -> marts
docker exec -i sabzi-warehouse psql -U sabzi -d sabzi < sql/ops_report.sql
```

To rerun the analysis, install `requirements-analysis.txt` and run
`jupyter nbconvert --to notebook --execute --inplace analysis/findings.ipynb`.

Tests and lint:

```
.venv\Scripts\python.exe -m pytest
.venv\Scripts\ruff.exe check .
```

There are about 90 tests. The API client is tested against responses I saved
from real calls (including broken ones), with a fake clock so the retry tests
don't actually wait. The database tests, including one that pushes a
deliberately messy day through the whole pipeline, run against a throwaway
PostgreSQL database. On every push, GitHub Actions runs the same tests against
a PostgreSQL container and checks that both DAGs load in the project's Airflow
image.

## What it doesn't do (yet)

- These are wholesale mandi prices, not what you'd pay in a shop.
- Markets don't all report every day, and some show up under more than one
  name. Delhi's Azadpur appears as "Azadpur", "APMC Azadpur" and
  "Azadpur APMC". I haven't merged market names; it would need a mapping file
  like the one I made for states.
- Two years is enough to see spikes, but not enough to be sure about seasons.
- The thresholds are my own calls: 30% for a spike, 5% rejected rows to block a
  day, and the price ranges for flagging. They're in `pipeline/config.py` and
  `pipeline/marts.py` if you want to change them.
- I load both the daily feed and the history API, and the analysis prefers
  history, but I haven't compared the two row by row for the same dates yet.
- It all runs on one laptop, so Airflow only works while Docker is running.
  A Windows scheduled task saves the daily feed as a backup. Moving it to a
  small cloud server and adding alerts for failed runs would be the next step.
