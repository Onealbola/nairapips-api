## Requested behavior

Owner explicitly requested automatic removal of unused MT5 pool accounts marked stale. The existing dashboard and API freshness rule is more than seven days from `created_at`. This is inventory cleanup, not broker-account deletion.

## Prepared implementation

`migrations/20261214_stale_unused_mt5_cleanup.sql` installs a database job every five minutes, at most 100 removals per run. The function accepts only unused inventory statuses (including explicit `stale`), older than seven days, with no assignment or archive fields. Missing dates, empty logins, duplicate logins and any links in the ownership, archive, purchase, trader, monitoring or package verification ledgers prevent deletion. Both phase and funded inventory use the same rule.

Short transaction locks serialize removal against assignment/history writes. Lock timeout is one second; scheduled statement timeout is 15 seconds. A failed run rolls back its deletions and audit insert together. The audit stores identifiers, account size, class and timestamps, never passwords. Only service-role callers may invoke the function; audit access is restricted.

The migration first runs 20 temporary fixture checks against the same function: only stale unused rows are removed; fresh, boundary, invalid-date, assigned, duplicate and linked rows remain; subsequent cleanup is idempotent. These checks must succeed in PostgreSQL before the production function/job is installed.

## Activation status

Initial attempts failed. Supabase migration returned `Failed to initialise history table: Connection terminated due to connection timeout`. The subsequent read-only activation check also timed out. Do not report tests passed, removals occurred, or the schedule enabled until database verification succeeds. No application deployment is needed for this database-only job.

Verify `public.np_cleanup_stale_unused_mt5()`, the named cron job `nairapips-stale-unused-mt5-cleanup`, its successful run details and `mt5_pool_cleanup_log` after activation. Reapplying the migration replaces the function and updates the named cron schedule.

## Activation verified

Subsequent migration succeeded, including all temporary PostgreSQL safeguard assertions. Verified cron job `nairapips-stale-unused-mt5-cleanup`, schedule `*/5 * * * *`, active=true. Immediate production invocation returned 0 eligible removals. The cleanup is active; no removal was needed on that invocation. Assigned/history protections remain enforced in the installed function.
