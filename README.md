# News bot

Docker web service for Hebrew news and Yemot. Upload this directory's files at the repository root.

Existing Render environment variables are used for Yemot access. The article queue scans every
30 seconds, keeps the two latest waiting items when the queue reaches 12, and has no daily upload
limit. A single publisher generates audio and uploads in FIFO order. TTS requests are spaced by
0.6 seconds after completion, and temporary failures are retried without blocking healthy sources.
The initial round selects one article per source in extension order. If a speech cooldown prevents
publication, that article is retained for retry.

Use /health for Render's health check and /monitor for external monitoring. /health includes
startup article links, body length, destination, confirmation status, queue and watchdog data.
A GitHub Actions workflow named Check news sources runs when source-related files change or by
manual dispatch. This check reads publishers only and does not upload audio or require Yemot credentials.
It can also be run as python check_sources.py in the deployed environment.
