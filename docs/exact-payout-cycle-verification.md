## Problem and behavior

Admin approval for Nwaogbo Precious Oluchi, MT5 486462006, showed “Cycle progress could not be verified” before the approval POST. The client required a fresh global cycle report. This report loads many purchases and account/payout batches, so unrelated read failure can block a valid individual action. Separately, staff_access classified `/admin/funded_cycle_progress` as Funded-only even though Payouts/Purchases screens depend on this read.

The existing authenticated cycle progress route now accepts an optional UUID payout_id. It resolves the exact payout, funded account and owned purchase, then loads the COMPLETE account and payout ledger for that purchase through the existing paginated reader and verifier. Finite cycle completion/reservations/identity checks stay enforced; unlimited/legacy terms are not assigned a fictional cap. Unknown or mismatched records fail closed. Global reports retain their existing behavior.

The hosted Admin loader installs payout-cycle-verification.js. Financial action buttons can initiate their own read verification when the global report is unavailable, while known cycle blocks remain blocked. Approval and payment preflight use a direct authenticated, no-store GET for the selected payout, with a 20-second deadline and session-change protection. Missing proof, mismatches, exhausted cycles, denied access and timeouts never proceed to a mutation. This read does not approve/pay anything, alter amounts or change renewal behavior.

Read-sharing permits Payouts, Purchases and Funded viewers to read the cycle feed. Mutation permissions are unchanged.

Tests cover exact purchase scoping, complete paid/reserved counts, finite limits, legacy terms, identity/read errors, auth/UUID checks, staff read-only permissions, global refresh failure, malformed/missing verification, denial, timeout and session isolation. No real payout is submitted, approved or paid in tests.

Production SQL connector reads timed out during investigation; the specific payout's current state could not be independently confirmed through that connector. Deployment and public script/version checks establish code delivery, not successful customer payment approval. Admin must retry approval on the refreshed page and report any actual remaining backend error.
