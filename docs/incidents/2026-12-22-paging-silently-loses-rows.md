# Paging through the API loses rows (2026-12-22)

## What happened
I downloaded the full daily feed in pages of 1000 (offset 0, 1000, 2000, ...).
I got 17,927 rows, which matches the `total` the API reports. But only 16,927
of them were unique. 1000 rows came twice, so 1000 other rows never came at
all. A simple "row count = total" check would not have caught this.

## How I found it
The profile in `check_apis.py` counts duplicate natural keys. It showed exactly
1000. That looked too round to be real duplicates, so I compared a few ways of
fetching the same day:

| Request | Rows | Unique |
|---|---|---|
| Full scan, no sort (run 1) | 17,927 | 16,927 |
| Full scan, no sort (run 2) | 17,927 | 16,927 |
| Full scan sorted by `state.keyword` | 17,927 | 17,512 |
| Only `commodity=Tomato` (one page) | 583 | 583 |
| Only `commodity=Green Chilli` (two pages) | 1,541 | 1,541 |

The repeated rows were spread over pages 1 to 3, not one whole page repeated.
The Tomato-only request returned 583 Tomato rows; the full scan had only 578.

## Cause (most likely)
The API's error messages show it runs on Elasticsearch. Offset paging on a
search index without a unique sort order isn't guaranteed to be stable, so
rows can move between pages from one request to the next. Sorting by
`state.keyword` (the only sort the daily API accepts) reduced the loss but
didn't remove it, because rows in the same state can still move.

The history API had 3,897 exact copies in one full day (21,890 rows). It's
probably the same cause, but I haven't confirmed it.

## Fix
- Don't page through big results. Split requests by commodity, then by state
  if needed, so each one fits in a single page (1000 rows or fewer).
- After each request, check that unique rows = `total`, and fail if not.
- Staging drops exact copies, and the count goes into the ops tables.
