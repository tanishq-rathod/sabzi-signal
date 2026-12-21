# Stage 0: what the APIs really look like

Checked on 22 Dec 2026 with `scripts/check_apis.py` and a real API key (about
220 calls in 342 s, no rate-limit errors at a 0.5 s pause), plus follow-up
probes on paging and filters.

## Confirmed facts

| Topic | Daily API (`9ef84268…`) | History API (`35985678…`) |
|---|---|---|
| Rows | 17,927 for 21 Dec 2026 (all with that `arrival_date`) | 83,843,502 in total; about 22,000 per weekday now |
| Date range | today only | **10 Jan 2001 to today**, about 1 day behind |
| JSON keys | `state`, `min_price`, … (already snake_case) | `State`, `Min_Price`, … (TitleCase) plus `Commodity_Code` |
| Price types | integers | **mixed**: text in old records (`"2862"`), integers and decimals (`1072.53`) in recent ones |
| `arrival_date` | `dd/mm/yyyy` text | `dd/mm/yyyy` text |
| Filters | `state.keyword` (exact), district, market, commodity, variety, grade (all word-match) | State, District, Commodity, Arrival_Date (accepts `dd-mm-yyyy`, `dd/mm/yyyy`, `yyyy-mm-dd`) |
| Sorting | only `sort[state.keyword]`; other fields return an error | `sort[Arrival_Date]` works |
| Errors | HTTP 200 with `"status": "error"` in the body | same backend |

**Rows for our 5 commodities (exact names):**

| | Tomato | Onion | Potato | Green Chilli | Garlic | Total |
|---|---|---|---|---|---|---|
| Daily feed, 21 Dec | 583 | 577 | 546 | 467 | 211 | 2,384 |
| History, 18 Dec (approx.*) | 623 | 737 | 478 | 575 | 306 | 2,719 |

\* From a paged full scan, which loses some rows (see problem 1 below).

**History coverage** (rows on one mid-June Wednesday per year): 44 rows in
2001, about 3,300 from 2003, about 8,000 from 2006, 12,000–14,000 in
2012–2023, and 21,000–22,000 in 2025–26. Before about 2006 the data is too
thin for market-level comparisons.

**Names:** 27 states in the daily feed, 28 in history (adds Chandigarh). Names
to map include `Keralam`, `Chattisgarh` (misspelled), `Pondicherry`
(officially Puducherry) and `NCT of Delhi`. Some market names have trailing
spaces (`"APMC Nagpur "`). 1,914 markets in the daily feed, 2,316 in one day
of history.

**Quality on these two days:** no empty values, every price parses, and every
row satisfies min ≤ modal ≤ max.

## Problems found

1. **Paging silently loses rows** (incident
   `2026-12-22-paging-silently-loses-rows.md`). A full daily scan returned
   17,927 rows but only 16,927 unique ones, the same on every run. Requests
   that fit in one page lose nothing.
2. **The commodity filter matches words** (incident
   `2026-12-22-commodity-filter-matches-words.md`). `Green Chilli` returns
   Green Peas, Ginger(Green) and others; `Potato` includes Sweet Potato.
3. **Same natural key, different prices.** In one history day, 268 natural
   keys had two or more different price rows, 25 of them in our commodities.
   Example: Nampur APMC, Onion Red Local, (205, 2325, 1900) and
   (400, 2005, 1700). These are real data conflicts, not paging copies.
4. **The API ignores Python's default User-Agent** (incident
   `2026-12-22-api-hangs-on-default-user-agent.md`).

## Changes to the plan

| Plan said | Change | Why |
|---|---|---|
| Daily: extract all pages (~18,000 rows) | Request each of our 5 commodities separately, split by state when a commodity has more than 1,000 rows, so **every request is a single page** | Paging loses rows (problem 1) |
| Filters select a commodity | Filters only narrow the request; staging keeps **exact** names from `config.py` | Problem 2 |
| Client retries on HTTP errors | Client also treats `"status": "error"` in a 200 response as a failure, and checks unique rows = `total` for each request | Errors hide in 200s; row counts alone can't catch lost rows |
| Dedupe on the natural key | Drop exact copies; for keys with conflicting prices, choose a rule in Stage 3 (keep, aggregate or flag) and count them in ops | Problem 3 |
| Prices are numbers | Cast every price, accepting text, integers or decimals | Mixed types in history |
| Missed daily runs lose data | A missed day can be recovered from the history API about one day later | History is updated daily |
| Backfill range unknown | Start around 2015 (≈ 26,000 calls, about 11 h at 1.5 s per call); final choice in Stage 7 | Data before about 2006 is thin; full history would take days |

## Still open
- Is the history `Commodity` filter also word-matching? Probably (same
  backend). To be confirmed in Stage 2.
- Compare the daily feed with history for 21 Dec once history has filled
  that date in.
- When does the daily feed switch to the next date? At 00:30 IST on 22 Dec
  it still showed 21 Dec. The Stage 1 collector will record this.
