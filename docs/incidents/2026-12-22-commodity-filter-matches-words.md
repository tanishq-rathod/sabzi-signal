# Commodity filter matches words, not exact names (2026-12-22)

## What happened
`filters[commodity]=Green Chilli` on the daily API returned 1,541 rows. Only
467 were Green Chilli. The others were Ginger(Green), Green Peas, Onion Green,
Banana - Green, Green Gram and so on. `Potato` also returned Sweet Potato,
and `Onion` returned Onion Green.

## How I found it
Section 2 of `check_apis.py` counts rows per commodity using the filter.
Section 3 counts names in a full download. They didn't match (1,541 vs 471 for
Green Chilli), so I fetched the filtered rows and listed the names in them.

## Cause
When I tried sorting by `market`, the API returned an Elasticsearch error
saying `market` is a text field. Text fields are split into words, so a
filter on them matches any row that shares a word. Only `state.keyword` is an
exact-match field, which explains its odd name.

That error also came back as HTTP 200, with `"status": "error"` in the body.

## Fix
- Use the filter only to narrow the request. Keep exact commodity names in
  `config.py` and filter on them in staging.
- Raw keeps everything the API returned, extra commodities included.
- The API client checks `status` in the response body, not just the HTTP code.
