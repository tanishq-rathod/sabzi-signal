# 2026-12-22: data.gov.in API never answers Python's default User-Agent

## What happened
The first run of `scripts/check_apis.py` failed on its very first request: four
attempts, each a 60-second read timeout, so the script spent about 4 minutes
before giving up. A `curl` call to the same URL a few minutes earlier had
answered in under a second.

## How it was found
Same URL, same key, sent three ways:

| Client / User-Agent                                   | Result                  |
|-------------------------------------------------------|-------------------------|
| `curl`                                                | answer in 0.6 s         |
| Python `requests`, default `python-requests/2.32.5`   | no answer, timeout      |
| Python `requests`, `curl/8.0`                         | HTTP 200 in 0.8 s       |
| Python `requests`, `mandi-price-pipeline/0.1 (...)`   | HTTP 200 in 0.9 s       |

The only difference between the failing and working Python calls is the
User-Agent header.

## Root cause
The server (or a firewall in front of it) silently drops requests whose
User-Agent starts with `python-requests`. It doesn't send an error back; it
just never replies, so the client waits until its timeout. We can't see the
server's configuration, so this is inferred from the test above, not confirmed
by the publisher.

## Fix
- Every request sends a descriptive User-Agent naming the project. It's honest
  (we don't pretend to be curl or a browser) and it works.
- Timeout lowered from 60 s to 30 s: a normal answer takes about 1 s, so a long
  timeout only delays finding a failure.
- The shared API client (Stage 2) must set this header, and a unit test will
  check that it does, so this can't come back quietly.

## Lesson
A timeout isn't always a slow server. When one tool works and another doesn't,
compare the requests header by header.
