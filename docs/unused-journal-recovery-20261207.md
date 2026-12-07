# Missing risk journals after a monitoring outage

The broker worker refuses an existing account with no local risk journal instead
of silently initializing its watermark. This remains the default.

The delivery now includes the existing verified-unused recovery hook for static
accounts with daily drawdown, extended to the purchased
`highest_closed_balance_percent` trailing formula. Recovery requires a fresh exact
broker login/server, coherent capital-only balance/equity, zero profit/credit,
complete funding-only history reconciling to the purchased capital, no executed
trades, no open positions, readable orders and no durable breach latch. The
trailing assessment must additionally have a verified peak equal to capital.

The authenticated collector endpoint validates immutable rule identity and proof
freshness. It inserts a missing cloud journal only; existing state, terminal
breaches and mismatched rules are never overwritten. Local journals are created
exclusively under the existing account lock. Accounts with trades, missing history,
zero/invalid capital or open exposure remain blocked for evidence-based recovery.
No prices, financial statuses, risk limits or broker credentials are edited.

The VPS archive includes current closed-balance support and this hook. Its
installer verifies checksums and the exact four workers/supervisor, backs up code,
and rolls one shard at a time. Each replacement must report the recovery release
and both history probes before continuing. State directories are not replaced.
The existing scheduler action must point to the V3.20 supervisor.

Verification: 49 focused tests cover recovery identity/history/exposure/latch
rejections, terminal-state preservation, both risk formula regressions and exact
archive delivery. Live broker and database verification remains necessary after
the owner runs the installer on the VPS.
