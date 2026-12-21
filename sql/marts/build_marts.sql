-- Rebuild all marts from marts.v_prices, in one transaction.
-- Full rebuild: it takes seconds at this size, and is simpler than tracking
-- which weeks changed. Parameters: %(spike_threshold)s (0.3 = 30% above baseline),
-- %(min_markets)s (fewest markets for a day to count in market_spread).

delete from marts.weekly_commodity_price;

insert into marts.weekly_commodity_price
select week_start, commodity, state,
       percentile_cont(0.5) within group (order by modal_price_per_kg),
       count(distinct (district, market)),
       count(*)
from marts.v_prices
group by week_start, commodity, state
union all
select week_start, commodity, 'All India',
       percentile_cont(0.5) within group (order by modal_price_per_kg),
       count(distinct (state, district, market)),
       count(*)
from marts.v_prices
group by week_start, commodity;

delete from marts.price_spikes;

insert into marts.price_spikes
select w.week_start, w.commodity, w.median_rs_per_kg, b.baseline,
       round(100 * (w.median_rs_per_kg / b.baseline::numeric - 1), 1),
       w.median_rs_per_kg > b.baseline * (1 + %(spike_threshold)s)
from marts.weekly_commodity_price w
cross join lateral (
    select percentile_cont(0.5) within group (order by p.median_rs_per_kg) as baseline,
           count(*) as weeks
    from marts.weekly_commodity_price p
    where p.commodity = w.commodity and p.state = 'All India'
      and p.week_start between w.week_start - 56 and w.week_start - 7
) b
where w.state = 'All India' and b.weeks = 8;  -- only weeks with a full 8-week history

delete from marts.market_spread;

insert into marts.market_spread
select date, commodity, count(*),
       min(price),
       percentile_cont(0.1) within group (order by price),
       percentile_cont(0.5) within group (order by price),
       percentile_cont(0.9) within group (order by price),
       max(price),
       round((percentile_cont(0.9) within group (order by price)
              / nullif(percentile_cont(0.1) within group (order by price), 0))::numeric, 2)
from (
    -- One price per market per day: a market can report several varieties.
    select date, commodity, state, district, market,
           percentile_cont(0.5) within group (order by modal_price_per_kg) as price
    from marts.v_prices
    group by date, commodity, state, district, market
) per_market
group by date, commodity
having count(*) >= %(min_markets)s;
