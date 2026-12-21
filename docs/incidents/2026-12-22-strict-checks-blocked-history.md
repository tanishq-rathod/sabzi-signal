# One bad row blocked whole days of history (2026-12-22)

## What happened
The first pipeline run over the backfilled history blocked almost every day
(about 100 of 116) from loading into core. The critical checks
`prices_positive` and `min_le_modal_le_max` failed on nearly all of them.

## How I found it
The run's `blocked_dates` listed almost every history day. Counting the failing
rows per day in `staging.prices`:

| | per day |
|---|---|
| rows | about 3,000 |
| rows with a zero price | 1.1 on average (at most 4) |
| rows where min <= modal <= max fails | 1.0 on average (at most 4) |
| share of bad rows overall | 0.07% |

Examples: `max_price = 0` next to a real modal price; `min = max = 0` with a
modal of Rs 34,000. The daily feed (2026) had none of these, so the checks
passed there.

## Cause
My design: a critical check failing on any row blocked the whole day. That's
right for problems with the batch, but wrong for a few bad rows: about 2 bad
rows were keeping about 3,000 good ones out.

## Fix: quarantine bad rows, block only bad days
- Cleaning now rejects rows with a zero or negative price, or with
  min/modal/max out of order, with those reasons. They go to
  `staging.rejected_rows` and are counted like any other rejected row.
- A new critical check, `rejected_share_below_limit`, blocks a day if more than
  5% of its in-scope rows were rejected (`config.MAX_REJECTED_SHARE`). A few bad
  rows are normal; a lot means something is wrong with the whole day.
- The old row-level critical checks stay as a safety net. After cleaning they
  should always pass, so a failure would mean a bug.
- So the fix reaches core: a date is reloaded into core whenever its staging
  was rebuilt, not only when there's a newer run, and
  `scripts/run_pipeline.py --rebuild` rebuilds every date from raw.

## Lesson
Decide what a check protects: the row or the batch. Bad rows get rejected and
counted; a bad batch gets stopped.
