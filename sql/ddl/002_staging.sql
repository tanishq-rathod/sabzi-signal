-- Staging layer: cleaned, typed rows, one set per (source, date), rebuilt from raw.
-- Each date comes from the newest complete run for that date.

create schema if not exists staging;

create table if not exists staging.prices (
    source              text          not null,  -- 'daily_api' or 'history_api'
    run_id              text          not null,  -- the raw run these rows came from
    arrival_date        date          not null,
    state               text          not null,  -- standardised (mappings/states.csv)
    state_raw           text          not null,  -- as the API spelled it
    district            text          not null,
    market              text          not null,
    commodity           text          not null,
    variety             text          not null,
    grade               text          not null,
    min_price           numeric(12,2) not null,  -- Rs per quintal (100 kg)
    max_price           numeric(12,2) not null,
    modal_price         numeric(12,2) not null,  -- the most common price that day
    modal_price_per_kg  numeric(12,4) not null,
    primary key (source, arrival_date, state, district, market, commodity, variety, grade)
);

-- Rows cleaning couldn't use, with the reason, so nothing disappears silently.
create table if not exists staging.rejected_rows (
    source         text  not null,
    run_id         text  not null,
    arrival_date   date  not null,  -- the date being built (the row's own date may be bad)
    reject_reason  text  not null,
    row_values     jsonb not null
);
create index if not exists rejected_rows_date_idx on staging.rejected_rows (source, arrival_date);

-- What each build did: which run it used and where every input row went.
-- input = out_of_scope + duplicates + rejected + clean
create table if not exists staging.builds (
    source        text        not null,
    arrival_date  date        not null,
    run_id        text        not null,
    input         integer     not null,
    out_of_scope  integer     not null,
    duplicates    integer     not null,
    rejected      integer     not null,
    clean         integer     not null,
    built_at      timestamptz not null default now(),
    primary key (source, arrival_date)
);
