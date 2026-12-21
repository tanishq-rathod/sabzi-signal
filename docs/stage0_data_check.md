# Stage 0: what the APIs really look like

Checked on 2026-12-21/22 with `scripts/check_apis.py`. The first run used
data.gov.in's public sample key, which returns at most 10 rows per call and is
heavily rate-limited, so the full-day scans (sections 3 and 7) still need a run
with a real key.

## Confirmed facts

| Topic | Daily API (`9ef84268…`) | History API (`35985678…`) |
|---|---|---|
| Rows | 17,915 for 2026-12-21 | 83,843,502 in total |
| Date range | today only | **2001-01-10 to today**, updated daily |
| JSON keys | `state`, `min_price`, … (already snake_case) | `State`, `Min_Price`, … (TitleCase) |
| Extra fields | none | `Commodity_Code` |
| Price type | integers | **strings** (`"2862"`) |
| `arrival_date` | `dd/mm/yyyy` string | `dd/mm/yyyy` string |
| Date filter | none | `filters[Arrival_Date]` accepts `dd-mm-yyyy`, `dd/mm/yyyy` and `yyyy-mm-dd` |
| Filters | `state.keyword`, district, market, commodity, variety, grade | State, District, Commodity, Arrival_Date (no market/variety/grade) |
| Sorting | not tested | `sort[Arrival_Date]=asc/desc` works |

- The garbled names (`Min_x0020_Price`) appear in the field *metadata*, not in
  the JSON record keys. We still normalise column names, because CSV exports
  and future API changes could expose them.
- Our five commodity names match exactly in both APIs (`Tomato`, `Onion`,
  `Potato`, `Green Chilli`, `Garlic`): every filter returned rows.
- Rows for our commodities: ~3,800 in today's daily feed; ~3,300 on a mid-June
  weekday in the history API.
- History rows per day: ~22,000 on weekdays, ~9,000–12,000 on Sundays. The
  current day has only a handful of rows, so history lags about one day.
- `Keralam` already appears as a state name in the daily feed. The name mapping
  will be needed from day one.
- The history API marks State and District filters as "mandatory", but
  requests without them work.

## Differences from the plan

1. **History doesn't stop at some old date. It's updated every day.** So
   "collect daily or the day is lost" isn't strictly true. The daily feed is
   still worth collecting: it's a separate source, it makes the cross-source
   reconciliation meaningful, and the history API could change. But a missed
   day can now be recovered by the backfill DAG.
2. **History has more rows per weekday (~22k) than the daily feed (~18k).**
   The cross-source reconciliation will probably show many "only in history"
   rows. That's a finding to explain, not a bug.
3. **History prices are text.** Parsing them is a cleaning step, with a
   quality check for values that won't parse.
4. **Backfill size.** Fetching by (date, commodity) is about 1 call each. Ten
   years × 365 days × 5 commodities is about 18,000 calls, roughly 8 hours at a
   polite pace, and about 12 million rows. We'll choose the start year in
   Stage 7, once we know your key's rate limit.
5. **When to collect the daily feed.** At 00:02 IST on 22 Dec the feed still
   showed 21 Dec, last updated 23:30 IST. Raw files will be partitioned by the
   `arrival_date` inside the data, not by the day the script ran.
6. **The API ignores Python's default User-Agent.** See
   `incidents/2026-12-22-api-hangs-on-default-user-agent.md`.

## Still to confirm with a real key
- `limit=1000` really returns 1000 rows.
- Full-day profile: exact state and market names, empty values, rows where
  `min <= modal <= max` fails, duplicate natural keys, and whether the daily
  feed contains any `arrival_date` other than today.
- Yearly coverage table, 2001 to 2026 (how thin are the early years?).
- How quickly your key hits HTTP 429.
