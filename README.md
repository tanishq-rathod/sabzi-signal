# mandi-price-pipeline

A data pipeline for daily wholesale prices of tomato, onion, potato, green
chilli and garlic in Indian mandis (agricultural markets), using open data
from data.gov.in.

The question: when these prices spike, which states and markets move first,
and how far apart are prices across markets on the same day?

**Status: work in progress.** I'm building it in stages. Stage 0 (checking
the source APIs) is done.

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

## Data

- Current Daily Price of Various Commodities from Various Markets (Mandi)
- Variety-wise Daily Market Prices Data of Commodity

Both are from data.gov.in under the Government Open Data License - India.
