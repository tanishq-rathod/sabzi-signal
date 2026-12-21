# Data dictionary

All prices from the source are in **rupees per quintal** (100 kg). Columns
ending `_per_kg` are divided by 100. Tables are created by `sql/ddl/*.sql`.

## Files: `data/raw/` (not in git)

| Path | Contents |
|---|---|
| `source=daily/date=YYYY-MM-DD/run=<run_id>/` | One run of the daily-feed collector. `date` is the `arrival_date` in the data. |
| `source=history/date=YYYY-MM-DD/run=<run_id>/` | One past day fetched from the history API. |
| `<Commodity>.json` | The API responses for that commodity, unchanged: a list of `{params, response}`. |
| `manifest.json` | Written last. `run_id`, `source`, `status` (complete / incomplete / failed), `rows_saved`, `arrival_dates`, `problems`, and per-commodity request counts. |

## raw: exactly what the API returned

**raw.runs**: one row per run folder loaded.

| Column | Meaning |
|---|---|
| source, run_id | Primary key. `daily_api` or `history_api`; run id like `20261221T203029Z` (UTC). |
| partition_date | The date folder the run was saved under. |
| status, rows_saved | From the manifest. |
| manifest | The whole manifest (jsonb). |
| loaded_at | When it was loaded. |

**raw.api_records**: one row per API record.

| Column | Meaning |
|---|---|
| id | Surrogate key. |
| _source, _run_id | The run it came from (foreign key to raw.runs). |
| _ingested_at | Load time. |
| request_params | The filters of the request (never the API key). |
| record | The record exactly as returned (jsonb). Daily keys are snake_case; history keys are TitleCase, with prices sometimes as text. |

## staging: cleaned, one set per (source, date)

**staging.prices**: clean rows. Primary key: source, arrival_date, state, district, market, commodity, variety, grade.

| Column | Meaning |
|---|---|
| source, run_id | The newest complete run for that date. |
| arrival_date | Date of the prices. |
| state | Standardised name (`pipeline/transform/mappings/states.csv`). |
| state_raw | The spelling in the source, e.g. `Keralam`. |
| district, market | Trimmed of spaces. |
| commodity | One of the five in `config.COMMODITIES`. |
| variety, grade | As reported. |
| min_price, max_price, modal_price | Rs per quintal. Modal is the most common price that day. |
| modal_price_per_kg | modal_price / 100. |

**staging.rejected_rows**: rows cleaning couldn't use: `source, run_id, arrival_date, reject_reason, row_values` (jsonb). Reasons: `missing required field`, `arrival_date is not dd/mm/yyyy`, `price is not a number`, `different prices for the same key`.

**staging.builds**: one row per (source, date): the run used and where every input row went. `input = out_of_scope + duplicates + rejected + clean`.

## core: star schema

| Table | Columns |
|---|---|
| **dim_date** | date_id (YYYYMMDD), date, year, month, iso_week, week_start (Monday), day_of_week (1 = Monday) |
| **dim_market** | market_id, state, district, market (unique together) |
| **dim_commodity** | commodity_id, commodity |
| **fact_daily_price** | date_id, market_id, commodity_id, variety, grade, source (together the primary key); min/max/modal_price, modal_price_per_kg, run_id, loaded_at |

Indexes on the fact table: (commodity_id, date_id) and (market_id, date_id).

## marts

| Table / view | Grain | Columns |
|---|---|---|
| **v_prices** (view) | one fact row | Core joined to its dimensions; history used where it exists, otherwise daily; rows in `ops.flagged_rows` left out. |
| **weekly_commodity_price** | week, commodity, state (plus `All India`) | median_rs_per_kg, markets, rows |
| **price_spikes** | week, commodity (All India) | median_rs_per_kg, baseline_rs_per_kg (median of the previous 8 weekly medians), pct_above_baseline, is_spike (> 30% above) |
| **market_spread** | date, commodity (days with at least 10 markets) | markets, min / p10 / median / p90 / max price per kg (each market's own median first), p90_p10_ratio |

## ops: what the pipeline did

| Table | Contents |
|---|---|
| **pipeline_runs** | run_id, job, started_at, finished_at, status (running / success / failed), rows_extracted, rows_loaded, rows_rejected, details (warnings, blocked dates, failures, mart sizes) |
| **dq_results** | One row per check per (source, date) per run: check_name, severity (critical / warning), status, failed_rows, details |
| **flagged_rows** | Rows a warning check flagged (natural key, check_name, value). Kept in core; left out of the marts. |
| **recon_results** | Per run: a summary row per reconciliation check (arrival_date null), plus each failing date with value_a, value_b and diff. |
