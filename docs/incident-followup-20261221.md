# Follow-up transaction containment — 21 December 2026

Two pending receipts submitted at 07:03 and 07:04 UTC belong to a newly registered
Temp Buyer profile using PLAIN80. A separate NGN50,000 funded payout request at
07:08 belongs to the profile benefiting from the already-held false referral
credits. These are application requests, not evidence of a new database bypass.

The `exact_profile_reversible_transaction_holds` database migration preserves
original purchase, account, payout and referral-profile evidence privately. It
places 18 purchases and the NGN50,000 open payout on reversible security review;
the existing NGN502,000 referral hold remains. Existing paid/cancelled payout
statuses are not rewritten. An earlier NGN1,000 record is marked paid in the
database; this is not independently verified bank settlement.

Private transaction holds cover the confirmed Farm identities and two linked
profiles. Four exact-owner database guards stop their new purchases, payouts,
referral requests/credits and approval/payment state changes. No shared referral
code, bank, IP range, broker account or normal customer is blanket-blocked. The
broader code-wide block was rejected by automatic safety review and was not
applied. Account monitoring settings and broker credentials were not changed.

The application denies the two linked profiles' existing sessions and normal
login/registration attempts, including the held Gmail identity's aliases.
Legacy purchase and payout submission now require a valid session matching the
trader ID. Legacy affiliate requests also verify the affiliate owner's email or
phone against the authenticated profile, never the submitted identity fields.
Custom checkout and referral requests retain their existing auth and
commercial checks. The same authenticated owner is passed to legacy handlers.
No financial thresholds, schedules, reset rules or assignment logic are changed.

The hosted customer bundles attach the existing session only to this API's
transaction routes. An already supplied Authorization header is preserved;
tokens are never added to unrelated domains. The older entry-page checkout
also sends its existing trader auth headers. Missing sessions produce an
explicit sign-in message rather than accepting unauthenticated liabilities.

Denials are recorded in server logs at most once per minute per reason/path.
No token, receipt content or password is logged. Releasing an incident hold
requires deliberate owner review of the private database hold and application
identity block; changing a purchase status alone cannot release it.

Real customers can still submit requests for manual review. A public-facing
business cannot assume every newly uploaded receipt proves payment: settlement
must still be verified before approval. Current containment does not establish
the actor or rule out prior copying of credentials.
