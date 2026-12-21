# Architecture

```mermaid
flowchart LR
    subgraph sources["data.gov.in"]
        D["Daily API<br/>(today only)"]
        H["History API<br/>(2001 to yesterday)"]
    end

    subgraph airflow["Airflow 3 (Docker)"]
        DI["daily_ingest<br/>18:30 and 23:30 IST"]
        HB["historical_backfill<br/>manual, month chunks"]
    end
    WT["Windows scheduled task<br/>(backup collector)"]

    D --> DI
    D --> WT
    H --> HB

    DI --> F[("data/raw<br/>JSON files, one folder per run,<br/>manifest.json written last")]
    WT --> F
    HB --> F

    subgraph pg["PostgreSQL (Docker)"]
        RAW[("raw<br/>records as jsonb")]
        STG[("staging<br/>clean rows + rejected rows")]
        Q{"quality checks"}
        CORE[("core<br/>star schema")]
        MARTS[("marts<br/>weekly prices, spikes,<br/>market spread")]
        OPS[("ops<br/>runs, check results, flagged rows,<br/>reconciliation")]
    end

    F --> RAW --> STG --> Q
    Q -- "day passes" --> CORE --> MARTS
    Q -. "results, flagged rows,<br/>blocked days" .-> OPS
    MARTS --> NB["analysis/findings.ipynb"]
```

## Layers

| Layer | What it holds | How it's written |
|---|---|---|
| `data/raw/` files | Every API response, unchanged | Each run gets a new folder; never overwritten |
| `raw` | The same records as jsonb, plus each run's manifest | Appended once per run, all or nothing; count must match the manifest |
| `staging` | Typed, cleaned rows; rejected rows with a reason; a build log | Per (source, date) from the newest complete run; delete-then-insert under a lock |
| `core` | `fact_daily_price` and dimensions for date, market and commodity | Per (source, date), after the quality checks pass; delete-then-insert under a lock |
| `marts` | Weekly prices, spike weeks, market-to-market spread | Rebuilt in full each run (seconds) |
| `ops` | Pipeline runs, check results, flagged rows, reconciliation | Appended each run |

## One run, step by step

1. **extract**: one request per commodity (split by state if over 1000 rows,
   never paged), each response checked against the API's `total`, saved to
   `data/raw`.
2. **load_raw**: every finished run folder that isn't in `raw.runs` yet.
3. **transform_staging**: every date with a newer complete run: clean, sort
   each row into a bucket, write staging.
4. **quality_checks**: every date waiting for core: critical checks (can block
   the date) and warnings (recorded).
5. **load_core**: the dates that passed.
6. **build_marts**: from `marts.v_prices`: history where it exists, otherwise
   the daily feed, and no flagged rows.
7. **reconcile**: for every date, API → raw → staging → core must add up.
8. **log_run**: final status in `ops.pipeline_runs`; the DAG run fails if a
   date was blocked or anything didn't reconcile.

The same steps run without Airflow via `scripts/run_pipeline.py`, which is
what the tests use.
