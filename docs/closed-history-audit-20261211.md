Read-only closed-balance audit extension — Dec11

David Obi MT5486434007, accounta6ae3d40-8c55-4f66-9da6-0c294bf8be96, has no available journal or cloud risk record. Worker logs correctly refuse unused-account recovery. Isolated auditDec11T06:27:36Z: capital2.5m,balance2467149.65,equity2481507.19,floating14357.54,eighttradingdeals,twoopenpositions,fullledgerreconciles. Purchased5%highest_closed_balance_percent confirmed readonly. No historical floating equity.

Extend existing isolated audit with diagnostic closed-ledger replay: exact initial purchased funding, unique tickets and chronological broker millisecond times, all trading commissions/swap/fees. Reject additional funding/withdrawals/credit or unknown adjustments rather than guess. Report highest closed balance,5%floor, first closed-history crossing retained even after recovery, and present equity crossing. Run only for the matching purchased formula and reconcile the replay to broker balance. Always flag missing floating history for review; no claim that replay clears prior breaches. No journal/status/rules writes or trading APIs were added. No recovery is authorized by this diagnostic alone.

8isolatedaudit tests cover chronology/peak/fees/retainedbreach/exactboundary/rejectedfunding/incompletehistory, isolated-session cleanup, credential redaction, only read APIs, and exact served payload.12deliverytests also pass.
