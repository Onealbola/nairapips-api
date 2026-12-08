Business overview connection and retry resilience — 8 December 2026

Observed: mobile overview showed “Failed to fetch” while refreshing, reported on two connections. Production metrics show busy/unavailable responses and client disconnects throughout the day. At investigation time readiness was healthy with idle business slots; a real browser successfully completed the site's cross-origin preflight and received the expected unauthenticated401. The last authenticated overview request visible in logs succeeded in2.1sec. These observations do not establish the exact cause of the customer's network failure or prove every admin module is fast.

Changes:
- Reuse only complete verified source snapshots for25sec rather than5sec. Preserve original generated/read timestamps and derive each selected reporting period from that same complete source. Failed reads still return503, never partial or invented totals.
- Concurrent manual overview requests wait within the bounded read deadline and share a complete read finishing after they began, rather than rejecting after200ms or each starting another read.
- Hosted overview override limits the whole browser attempt to20sec, including retries, aborts fetch, and re-enables Refresh even if a transport promise never settles. Failure text clears when a fresh attempt starts. Automatic failures back off60–300sec; manual Refresh remains available. Duplicate old cPanel timers are suppressed. Identity changes reset retries and discard earlier staff results.
- Deliver via the existing community-workspace hosted script; no cPanel upload required. Existing inline module timers call the replaced global refresher.

Validation:20 overview backend tests include concurrent manual callers,25sec reuse, complete paging/deadlines, auth and financial record semantics. Dedicated browser coverage tests hung transport/deadline/backoff; overview component regression checks exact totals/drilldowns/periods/escaping/session isolation. Full/split admin login-refresh regression covers the actual updated hosted bundle. No financial writes or business-rule changes.
