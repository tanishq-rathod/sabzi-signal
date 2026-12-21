-- Marts: small tables that answer the project's question, rebuilt from core.

create schema if not exists marts;

-- The prices the marts use: one source per date, and no flagged rows.
-- A date with history data uses only history (it's more complete); otherwise the
-- daily feed is used (the last day or two, before history fills in).
create or replace view marts.v_prices as
select d.date, d.week_start, m.state, m.district, m.market, c.commodity,
       f.variety, f.grade, f.source, f.modal_price_per_kg
from core.fact_daily_price f
join core.dim_date d using (date_id)
join core.dim_market m using (market_id)
join core.dim_commodity c using (commodity_id)
where (f.source = 'history_api'
       or not exists (select 1 from core.fact_daily_price h
                      where h.source = 'history_api' and h.date_id = f.date_id))
  and not exists (select 1 from ops.flagged_rows x
                  where x.source = f.source and x.arrival_date = d.date
                    and x.state = m.state and x.district = m.district and x.market = m.market
                    and x.commodity = c.commodity and x.variety = f.variety
                    and x.grade = f.grade);

-- Median price per week, per commodity and state, plus an 'All India' row.
create table if not exists marts.weekly_commodity_price (
    week_start        date          not null,
    commodity         text          not null,
    state             text          not null,
    median_rs_per_kg  numeric(12,2) not null,
    markets           integer       not null,
    rows              integer       not null,
    primary key (week_start, commodity, state)
);

-- All-India weekly median compared with the median of the 8 weeks before it.
create table if not exists marts.price_spikes (
    week_start          date          not null,
    commodity           text          not null,
    median_rs_per_kg    numeric(12,2) not null,
    baseline_rs_per_kg  numeric(12,2) not null,  -- median of the previous 8 weekly medians
    pct_above_baseline  numeric(8,1)  not null,
    is_spike            boolean       not null,
    primary key (week_start, commodity)
);

-- How far apart markets are on the same day (each market's own median first).
create table if not exists marts.market_spread (
    date            date          not null,
    commodity       text          not null,
    markets         integer       not null,
    min_rs_per_kg   numeric(12,2) not null,
    p10_rs_per_kg   numeric(12,2) not null,
    median_rs_per_kg numeric(12,2) not null,
    p90_rs_per_kg   numeric(12,2) not null,
    max_rs_per_kg   numeric(12,2) not null,
    p90_p10_ratio   numeric(8,2),  -- 3.0 = the dearer markets charge 3x the cheaper ones
    primary key (date, commodity)
);
