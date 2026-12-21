# Stage 0: checking the two APIs

Before building anything I wrote `scripts/check_apis.py` to see what the APIs
actually return. Run on 22 Dec 2026 with my own key: roughly 220 calls in
342 s, no rate limiting at a 0.5 s pause between calls. Output is saved to
`data/stage0/` (not committed).

## Daily API (current day only)
- 17,927 rows, all with `arrival_date` 21/12/2026 (fetched just after midnight
  IST on the 22nd, so the feed hadn't switched to the new day yet).
- Keys are already snake_case (`min_price`). The odd names like
  `Min_x0020_Price` only show up in the field metadata.
- Prices are integers. Dates are `dd/mm/yyyy` strings.
- Our 5 commodities on that day: Tomato 583, Onion 577, Potato 546,
  Green Chilli 467, Garlic 211 (2,384 rows).

## History API
- 83.8 million rows, from 10 Jan 2001 to 21 Dec 2026. On the 22nd, the 21st
  had only 6 rows, so the latest day fills in over about a day.
- Keys are TitleCase (`Min_Price`), and there's an extra `Commodity_Code`.
- Price types are mixed: strings in old rows (`"2862"` in 2006), integers and
  some decimals (`1072.53`) in recent rows.
- The date filter accepts `dd-mm-yyyy`, `dd/mm/yyyy` and `yyyy-mm-dd`.
  Sorting by `Arrival_Date` works.
- Rows on one mid-June Wednesday per year: 44 in 2001; 2,500–3,300 in
  2003–05; 6,000–8,700 in 2006–11; 10,000–15,000 in 2012–23; about
  22,000 in 2025.
- About 22,000 rows on a recent weekday, 9,000–12,500 on Sundays.

## Names and quality
- 27 states in the daily feed, 28 in history (Chandigarh as well). Names that
  need mapping include `Keralam`, `Chattisgarh`, `Pondicherry` and
  `NCT of Delhi`. Some market names have trailing spaces (`"APMC Nagpur "`).
- On the two days I scanned: no empty values, every price parsed, and every
  row had min <= modal <= max.
- 268 natural keys in one history day had two different sets of prices (25 of
  them in our commodities). Example: Nampur APMC, Onion, Red, Local had
  (205, 2325, 1900) and (400, 2005, 1700). These are real conflicts in the
  data, not paging copies.

## Problems (see docs/incidents/)
1. Paging with offset loses rows: 16,927 unique out of 17,927.
2. The commodity filter matches words: `Green Chilli` returns Green Peas too.
3. Errors come back as HTTP 200 with `"status": "error"` in the body.
4. The API doesn't respond to Python's default User-Agent.

## What this changes in the plan
- **Extraction:** one request per commodity (split by state when it's over
  1000 rows) so nothing needs paging. Check unique rows = `total` each time.
- **Filtering:** exact commodity names are applied in staging, not trusted to
  the API filter.
- **Prices:** cast everything to numbers, whatever type arrives.
- **Duplicates:** drop exact copies. For keys with conflicting prices, pick a
  rule in Stage 3 and count how often it happens.
- **Missed days:** a day the daily job misses can be recovered from the history
  API about a day later.
- **Backfill:** data before about 2006 is thin, and going back to 2015 would
  take roughly 26,000 calls (around 11 hours at the speed seen here). Decided
  later: backfill only the last 2 years (see `decisions.md`).

## Not checked yet
- Whether the history `Commodity` filter also matches words.
- Daily vs history for the same date (history hadn't filled in 21 Dec yet).
- What time the daily feed switches to the new day.
