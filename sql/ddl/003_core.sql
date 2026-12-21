-- Core layer: a small star schema. One fact table of daily prices and three
-- dimensions. Loaded from staging, one (source, date) at a time.

create schema if not exists core;

create table if not exists core.dim_date (
    date_id      integer primary key,   -- YYYYMMDD, e.g. 20261221
    date         date    not null unique,
    year         integer not null,
    month        integer not null,
    iso_week     integer not null,
    week_start   date    not null,      -- the Monday of that week
    day_of_week  integer not null       -- 1 = Monday ... 7 = Sunday
);

create table if not exists core.dim_market (
    market_id  integer generated always as identity primary key,
    state      text not null,
    district   text not null,
    market     text not null,
    unique (state, district, market)
);

create table if not exists core.dim_commodity (
    commodity_id  integer generated always as identity primary key,
    commodity     text not null unique
);

create table if not exists core.fact_daily_price (
    date_id             integer       not null references core.dim_date,
    market_id           integer       not null references core.dim_market,
    commodity_id        integer       not null references core.dim_commodity,
    variety             text          not null,
    grade               text          not null,
    source              text          not null,  -- 'daily_api' or 'history_api'
    min_price           numeric(12,2) not null,  -- Rs per quintal
    max_price           numeric(12,2) not null,
    modal_price         numeric(12,2) not null,
    modal_price_per_kg  numeric(12,4) not null,
    run_id              text          not null,
    loaded_at           timestamptz   not null default now(),
    primary key (date_id, market_id, commodity_id, variety, grade, source)
);

-- The two common ways in: one commodity over time, and one market over time.
-- (The primary key already starts with date_id, which covers "all prices on a day".)
create index if not exists fact_commodity_date_idx on core.fact_daily_price (commodity_id, date_id);
create index if not exists fact_market_date_idx on core.fact_daily_price (market_id, date_id);
