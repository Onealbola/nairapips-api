## Current production behavior

Cleanup runs every five minutes and removes only unused pool inventory older than FOUR days, matching the final V80 assignment authority and dashboard `npMT5Freshness` default. The initial seven-day implementation used a superseded constant near the top of app.py. This was an implementation mistake and was corrected after the owner reported six stale accounts.

Assigned fields, ownership/archives/purchases/trader history, duplicate logins, package verification links and prior monitoring all prevent deletion. Phase and funded inventory use the same rule. MT5 broker accounts are not closed; only unused pool inventory is deleted. Audit records contain no passwords.

## Monitoring history performance and protection

Repeated trimmed-login scans over approximately 1.2 million monitoring events and 0.5 million snapshots exceeded the cleanup deadline. Initial index attempts rolled back. Final implementation uses `mt5_pool_used_login_history`, a normalized, indexed login ledger backfilled from BOTH existing monitoring tables. Triggers on both tables capture new or changed logins. The cleanup function returns zero while `mt5_pool_cleanup_history_state.ready` is false. Historical monitoring protection is retained without recurrent full scans or locks on monitoring tables.

Registry schema/triggers: `20261216_mt5_cleanup_history_registry.sql`. Final function and temporary PostgreSQL regression fixtures: `20261216_mt5_cleanup_indexed_history.sql`. The migration validates protection for fresh/boundary dates, assignments, ownership links, archives, purchases, trader mirrors, monitoring, package links, duplicates, missing dates, and idempotency. It also verifies that unready monitoring history blocks cleanup.

For a new installation, install registry/triggers first; backfill distinct nonempty btrim(mt5_login) from monitoring_events and monitoring_snapshots with INSERT ... ON CONFLICT DO NOTHING; only after BOTH backfills succeed set readiness true and enable the named cron job through cron.alter_job. Never mark the registry ready before both source ledgers are included. Existing production initialization is complete.

## Verified outcome, 16 December 2026

Audit confirms TEN stale unused accounts removed at 10:25 UTC: 486433541, 486433572, 477983995, 477984000, 486439570, 486439610, 477988544, 486441524, 486441529, 486441532. The remaining old available row, 477075889, has assignment, ownership, archive and monitoring history and was preserved.

Final verified state: job active=true, schedule */5 * * * *, history ready=true, two enabled monitoring-history triggers, installed cleanup uses the indexed history ledger. Subsequent immediate invocation returned zero because qualifying rows had already been removed. Pool assigned count increased from 1200 to 1204 during normal business; cleanup never targets assigned status. No trader-account deletion or broker trading action was performed.
