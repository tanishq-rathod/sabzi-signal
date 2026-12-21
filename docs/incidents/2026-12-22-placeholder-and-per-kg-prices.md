# Some markets report placeholder or wrongly scaled prices (2026-12-22)

## What happened
After the first staging build (daily feed, 21 Dec 2026), the cheapest modal
price for tomato, onion and potato was Rs 0.0001 per kg, which is impossible.

## How I found it
A summary query on `staging.prices` (min, median and max price per kg for each
commodity) showed minimums far below anything realistic. Listing the extreme
rows:

| Market | Commodity | min / max / modal (Rs per quintal) |
|---|---|---|
| Patti APMC, Punjab | Tomato, Onion, Potato | 0.01 / 0.01 / 0.01 |
| Jeerapur (F&V) APMC, Madhya Pradesh | Potato | 4 / 4 / 4 |
| Jeerapur (F&V) APMC, Madhya Pradesh | Tomato | 5 / 5 / 5 |
| Jeerapur (F&V) APMC, Madhya Pradesh | Green Chilli | 10 / 10 / 10 |
| Kadamtala, Tripura | Green Chilli | 20,000 / 25,000 / 22,000 |
| Diglipur, Andaman and Nicobar Islands | Green Chilli | 40,000 / 50,000 / 45,000 |

6 of 2,386 rows are clearly wrong (prices under Rs 100 per quintal). The
median prices (tomato about Rs 22/kg, onion Rs 33/kg) were not affected much.

## Cause (best guess)
- Patti APMC: 0.01 for every commodity looks like a placeholder for "no
  price", not a real trade.
- Jeerapur: Rs 4, 5 and 10 are realistic prices **per kg**, so these were
  probably entered per kg instead of per quintal.
- The green chilli prices (Rs 220 and Rs 450 per kg) might be real in remote
  places, or might be errors. I can't tell from the data.

These rows pass every format check: the dates and numbers parse, and
min <= modal <= max holds. Only a plausibility check can catch them.

## Fix
- Staging keeps these rows unchanged. Staging's job is to get the format right,
  and silently deleting or "correcting" prices would hide the problem.
- A warning-level quality check (`modal_price_plausible`, Stage 5) flags modal
  prices outside a plausible range per commodity (`config.PLAUSIBLE_RS_PER_KG`).
  On this day it flagged all six rows above, plus the Rs 450/kg green chilli.
  Flagged rows stay in core and are listed in `ops.flagged_rows`; the marts
  leave them out.
