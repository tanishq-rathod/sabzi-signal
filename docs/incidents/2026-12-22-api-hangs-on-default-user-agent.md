# API hangs on Python's default User-Agent (2026-12-22)

## What happened
The first run of `scripts/check_apis.py` got no response at all. It timed out
4 times (60 s each) and gave up after about 4 minutes. A `curl` call to the
same URL a few minutes earlier had come back in under a second.

## How I found it
Same URL, same key (the public sample key), sent different ways:

- `curl`: response in 0.6 s (HTTP 429, because the shared sample key was rate
  limited, but the server did reply)
- `requests` with its default User-Agent `python-requests/2.32.5`: no
  response, timed out (tried with 40 s and 25 s timeouts)
- `requests` with User-Agent `curl/8.0`: HTTP 200 in 0.8 s
- `requests` with User-Agent `mandi-price-pipeline/0.1 (portfolio data project)`
  (the project's name at the time): HTTP 200 in 0.9 s

Only the User-Agent changed between the calls that failed and the ones that
worked.

## Cause (best guess)
Something in front of the API, probably a firewall or bot filter, drops
requests that say `python-requests` without sending back an error. I can't see
their setup, so this is based only on the test above.

## Fix
- Send a User-Agent with the project name. I didn't want to pretend to be curl
  or a browser.
- Timeout reduced from 60 s to 30 s. Normal responses take about 1 s, so 60 s
  just made the problem slower to notice.
- The shared API client (`pipeline/extract/datagov_client.py`) sends the same
  header, checked by `test_sends_user_agent_key_format_and_timeout`.
