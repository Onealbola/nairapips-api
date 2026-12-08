# Referral withdrawal visibility

Trader referral withdrawals are saved in `np2_referral_payout_requests`. The
existing Affiliates admin list read only `affiliate_payout_requests`, so a valid
pending withdrawal could reserve commission on the trader's side yet be absent
from the admin list.

The admin list now reads both current referral and legacy affiliate requests,
adds current trader/profile labels, and sorts the combined result. Referral IDs
are prefixed with `np2:` at the UI boundary so reviews cannot hit the legacy table.
No requests are copied, recreated or automatically approved/paid.

Referral reviews retain the NP2 reservation ledger: pending/approved/processing
may be approved, paid or rejected as appropriate. Paid/rejected are terminal;
repeated identical decisions are idempotent. Changes compare the original status
and updated timestamp. Owner identity is verified and authenticated staff identity
is audited. Legacy affiliate updates keep their existing commission-ID workflow.
The NP2 balance summary already reserves pending/approved/processing/paid amounts,
so marking its legacy commission IDs paid would be incorrect and is not done.

The hosted admin workspace adds a 30-second list refresh and a manual refresh
button. Only the withdrawal table is replaced, preserving other form drafts.
Loading errors retain confirmed records and show an error instead of silently
showing an empty queue. Late responses from a previous staff session are ignored.
Existing cPanel pages use this hosted workspace; no cPanel replacement is needed.

Verification: 47 backend/access/delivery tests, plus a browser check covering safe
rendering, review source IDs, refresh, error retention, terminal actions and session
changes. Production database reads found three pending current referral requests;
the historical NP and legacy affiliate request tables were empty. No real request
status or bank/payment data was changed during verification.
