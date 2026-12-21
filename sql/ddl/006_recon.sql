-- Reconciliation results: does every row add up from the API to core?
-- One summary row per check per run (arrival_date null), plus one row per failing date.

create table if not exists ops.recon_results (
    id            bigint generated always as identity primary key,
    run_id        text        not null,
    source        text,
    arrival_date  date,                 -- null on the summary row
    check_name    text        not null,
    value_a       numeric,              -- e.g. rows in the manifest
    value_b       numeric,              -- e.g. rows in raw
    diff          numeric,
    status        text        not null, -- pass / fail
    checked_at    timestamptz not null default now()
);
create index if not exists recon_results_run_idx on ops.recon_results (run_id);
