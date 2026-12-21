# 2026-12-22: paging through the API silently loses rows

## What happened
A full scan of the daily feed (offset 0, 1000, 2000, … up to the reported
total of 17,927) returned 17,927 rows, but only 16,927 were unique. 1,000 rows
came back twice, so 1,000 real rows were never returned. The row count matched
the API's `total`, so a simple "did we get everything?" check would have passed.

## How it was found
The Stage 0 profile counted duplicate natural keys and found exactly 1,000: a
suspiciously round number. Further checks:

| Test | Rows returned | Unique |
|---|---|---|
| Full scan, no sort (run 1) | 17,927 | 16,927 |
| Full scan, no sort (run 2) | 17,927 | 16,927 |
| Full scan, `sort[state.keyword]=asc` | 17,927 | 17,512 |
| `filters[commodity]=Tomato` (583 rows, one page) | 583 | 583 |
| `filters[commodity]=Green Chilli` (1,541 rows, two pages) | 1,541 | 1,541 |

The copies are spread across pages 1–3, not one repeated page. The full scan
had 578 Tomato rows; the Tomato-only request had 583. The history API showed
the same pattern: 3,897 exact copies in a 21,890-row day.

## Root cause
The API is Elasticsearch underneath (its error messages say so). Offset paging
without a unique, stable sort order lets rows move between pages from one
request to the next. Sorting by `state.keyword` (the only sortable field)
narrows this down but doesn't fix it, because rows within a state still have
no fixed order.

## Fix
- Never page through large results. Split each request (by commodity, then by
  state if needed) until it fits in one page of at most 1,000 rows.
- After every request, check that the unique rows received equal the API's
  `total`. If not, fail loudly; never pass silently.
- Exact duplicate rows are dropped in staging. Their count is recorded in the
  ops tables, not hidden.

## Lesson
"Row count matches the source's total" isn't enough. Check uniqueness too.
