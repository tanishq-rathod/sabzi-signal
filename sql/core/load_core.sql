-- Load one (source, date) from staging into the star schema.
-- Parameters: %(source)s, %(day)s. Run inside one transaction.
-- Dimensions only ever grow; facts for that source and date are replaced
-- (delete-then-insert), so a reload never creates duplicates.

insert into core.dim_date (date_id, date, year, month, iso_week, week_start, day_of_week)
select to_char(d, 'YYYYMMDD')::integer,
       d,
       extract(year from d)::integer,
       extract(month from d)::integer,
       extract(week from d)::integer,
       date_trunc('week', d)::date,
       extract(isodow from d)::integer
from (select %(day)s::date as d) as one_day
on conflict (date_id) do nothing;

insert into core.dim_market (state, district, market)
select distinct state, district, market
from staging.prices
where source = %(source)s and arrival_date = %(day)s
on conflict (state, district, market) do nothing;

insert into core.dim_commodity (commodity)
select distinct commodity
from staging.prices
where source = %(source)s and arrival_date = %(day)s
on conflict (commodity) do nothing;

delete from core.fact_daily_price
where source = %(source)s
  and date_id = to_char(%(day)s::date, 'YYYYMMDD')::integer;

insert into core.fact_daily_price
    (date_id, market_id, commodity_id, variety, grade, source,
     min_price, max_price, modal_price, modal_price_per_kg, run_id)
select to_char(s.arrival_date, 'YYYYMMDD')::integer,
       m.market_id,
       c.commodity_id,
       s.variety,
       s.grade,
       s.source,
       s.min_price,
       s.max_price,
       s.modal_price,
       s.modal_price_per_kg,
       s.run_id
from staging.prices as s
join core.dim_market as m using (state, district, market)
join core.dim_commodity as c using (commodity)
where s.source = %(source)s and s.arrival_date = %(day)s;
