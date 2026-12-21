-- Ops layer: what the pipeline did, and what the quality checks found.

create schema if not exists ops;

-- One row per pipeline run (a script run or an Airflow DAG run).
create table if not exists ops.pipeline_runs (
    run_id          text primary key,
    job             text        not null,  -- e.g. 'daily_ingest', 'local_pipeline'
    started_at      timestamptz not null default now(),
    finished_at     timestamptz,
    status          text        not null,  -- running / success / failed
    rows_extracted  integer,               -- raw rows loaded in this run
    rows_loaded     integer,               -- core fact rows loaded in this run
    rows_rejected   integer,               -- rows cleaning rejected in this run
    details         jsonb
);

-- One row per check per (source, date) per pipeline run.
create table if not exists ops.dq_results (
    id            bigint generated always as identity primary key,
    run_id        text        not null,
    source        text        not null,
    arrival_date  date        not null,
    check_name    text        not null,
    severity      text        not null,  -- critical (blocks the date) / warning
    status        text        not null,  -- pass / fail
    failed_rows   integer     not null,
    details       text,
    checked_at    timestamptz not null default now()
);
create index if not exists dq_results_date_idx on ops.dq_results (source, arrival_date);

-- Rows a warning check flagged (e.g. a price of Rs 0.01). Kept in core, but the
-- marts leave them out. Replaced each time the checks run for that date.
create table if not exists ops.flagged_rows (
    source        text          not null,
    arrival_date  date          not null,
    state         text          not null,
    district      text          not null,
    market        text          not null,
    commodity     text          not null,
    variety       text          not null,
    grade         text          not null,
    check_name    text          not null,
    value         numeric(12,4),
    primary key (source, arrival_date, state, district, market, commodity, variety, grade, check_name)
);
