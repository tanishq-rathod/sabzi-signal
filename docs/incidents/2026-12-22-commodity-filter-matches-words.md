# 2026-12-22: the commodity filter matches words, not exact names

## What happened
`filters[commodity]=Green Chilli` on the daily API returned 1,541 rows. Only
467 of them were Green Chilli. The rest were Ginger(Green), Green Peas,
Onion Green, Banana - Green, Green Gram and other commodities containing
"Green". `Potato` also returned Sweet Potato, and `Onion` returned Onion Green.

## How it was found
Section 2 of the Stage 0 script counted rows per commodity through the filter.
Section 3 counted names in a full download. The numbers didn't match
(Green Chilli: 1,541 vs 471), so we fetched the filtered rows and listed the
commodity names they actually contained.

## Root cause
In the API's search index, `commodity`, `market`, `district` and the other
fields are stored as *text*, which the search engine splits into words. A
filter on a text field matches any record sharing a word. Only
`state.keyword` is stored as an exact value, which is why the API uses that
odd filter name. The same error message showed a second trap: invalid requests
return HTTP 200 with `"status": "error"` in the body.

## Fix
- Use the filter only to narrow the request. Keep exact names in code:
  staging keeps rows whose commodity is exactly one of the configured names.
- Raw storage keeps everything the API returned, including the extra
  commodities, because raw means "what the source sent".
- The API client checks `status` in the body, not just the HTTP code.

## Lesson
A filter parameter isn't necessarily an equality test. Check what it returns
before trusting it.
