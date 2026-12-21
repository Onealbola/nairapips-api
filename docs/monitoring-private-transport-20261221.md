# Restore monitoring after the business-data lockdown

The monitoring service previously used anonymous database access. Restoring
those grants would reopen the incident exposure. Exporting a database master
credential was rejected by automatic approval review; no credential was copied
or stored. The owner instructed restoration without reopening intruder access.

The replacement uses the already-configured private collector key between the
monitoring server and the main API. A bounded backend gateway retains database
credentials only on the main API. It forwards an explicit set of operational
reads, evidence inserts, exact-record updates, registry retirement and exact
drawdown journals. Purchase creation/approval, payout writes, arbitrary RPCs,
deletion and identity/commercial changes are rejected. Public credentials cannot
access this gateway. Responses are private/no-store, redirects and automatic
mutation retries are disabled, and failing-row details are not echoed.

Legacy main-API fleet feeds are protected before heartbeat hooks execute.
Existing fleet traffic may use its collector key or the owner-documented fleet
address 163.5.178.142, verified through the trusted proxy chain. Staff requests
must authenticate normally. The monitoring service applies the same boundary;
public probes contain no account records. The old unauthenticated browser feed
is intentionally denied; current authenticated main-API account data remains
the production source. Review any remaining legacy client dependence separately.

Deployment order: main API gateway first, verify live commit and public denial;
then monitoring transport and access gate. Verify successful authenticated
registry requests, fleet roster responses, fresh account observations, and absence
of new permission errors. Keep public database access disabled throughout.

Validation: 40 targeted main-API tests pass; 24 monitoring boundary/transport/
capacity/roster/collector tests pass, including the socket test run outside the
restricted socket sandbox. One unrelated existing request-admission asset test
expects an outdated reset-activities release marker; no asset was modified by
this change. No test sends financial mutations to production.
