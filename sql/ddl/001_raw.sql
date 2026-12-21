-- Raw layer: exactly what the API returned, one row per record, never updated.
-- Records are kept as JSON so a change in the API's columns can't break loading;
-- parsing into typed columns happens in staging.
-- Safe to run again: everything is "if not exists".

create schema if not exists raw;

-- One row per collector run that was loaded (its manifest.json).
create table if not exists raw.runs (
    source          text        not null,  -- 'daily_api' or 'history_api'
    run_id          text        not null,  -- e.g. 20261221T192912Z
    partition_date  date        not null,  -- the arrival_date folder the run was saved under
    status          text        not null,  -- complete / incomplete / failed, from the manifest
    rows_saved      integer     not null,
    manifest        jsonb       not null,
    loaded_at       timestamptz not null default now(),
    primary key (source, run_id)
);

create table if not exists raw.api_records (
    id              bigint generated always as identity primary key,
    _source         text        not null,
    _run_id         text        not null,
    _ingested_at    timestamptz not null default now(),
    request_params  jsonb       not null,  -- the filters used (never the API key)
    record          jsonb       not null,  -- the record exactly as returned
    foreign key (_source, _run_id) references raw.runs (source, run_id)
);

create index if not exists api_records_run_idx on raw.api_records (_source, _run_id);
