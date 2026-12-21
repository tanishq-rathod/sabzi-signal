# Test fixtures

Small API responses used by the tests, so tests never call the real API.
They were saved from real calls on 22 Dec 2026 (key removed) and cut down.

| File | What it is |
|---|---|
| `daily_page.json` | Real daily-feed response for Tomato, cut to 3 rows (`total` and `count` set to 3) |
| `daily_page_repeated_row.json` | Same, but row 3 replaced by a copy of row 1 (what unstable paging produces) |
| `daily_page_missing_rows.json` | Same, but `total` says 5 while only 3 rows came back |
| `history_page_old.json` | Real history response, first 3 rows (2006): prices are strings |
| `history_page_recent.json` | Real history response, Tomato on 18 Dec 2026, 3 rows: prices are numbers, one a decimal. `total` is the real 744 |
| `error_in_200.json` | Real body returned with HTTP 200 when sorting by `market`: `"status": "error"` |
| `key_not_authorised.json` | Real body returned with HTTP 403 for a wrong key |
