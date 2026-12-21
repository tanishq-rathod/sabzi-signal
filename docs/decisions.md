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

## Fake session and clock in tests
The client takes the HTTP session, `sleep` and the clock as arguments. Tests pass
fakes, so they never call the real API, and retry tests don't really wait
2, 4, 8 and 16 seconds.

## Reading .env by hand
It's one value. A few lines of code were simpler than adding python-dotenv.
