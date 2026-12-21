-- Monitoring report. Run with:
--   docker exec -i sabzi-warehouse psql -U sabzi -d sabzi < sql/ops_report.sql

\echo '== Last run of each job, and the last successful one'
select job,
       max(started_at) as last_run,
       max(started_at) filter (where status = 'success') as last_success,
       (array_agg(status order by started_at desc))[1] as last_status
from ops.pipeline_runs
group by job
order by job;

\echo '== Data freshness: newest date in core, per source'
select f.source, max(d.date) as newest_date, current_date - max(d.date) as days_behind
from core.fact_daily_price f
join core.dim_date d using (date_id)
group by f.source;

\echo '== Rows per day in core, last 14 days'
select d.date, f.source, count(*) as rows
from core.fact_daily_price f
join core.dim_date d using (date_id)
where d.date >= current_date - 14
group by d.date, f.source
order by d.date desc, f.source;

\echo '== Failed quality checks, last 7 days of runs'
select q.arrival_date, q.source, q.check_name, q.severity, q.failed_rows, q.details
from ops.dq_results q
where q.status = 'fail' and q.checked_at >= now() - interval '7 days'
order by q.checked_at desc
limit 30;

\echo '== Reconciliation, latest run'
select check_name, value_a as dates_checked, diff as dates_failed, status
from ops.recon_results
where arrival_date is null
  and run_id = (select run_id from ops.recon_results order by checked_at desc limit 1)
order by check_name;
