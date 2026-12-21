# Unauthorized Farm records — 21 December 2026

The owner confirmed no bulk purchase or Farm import was authorized. Read-only
inspection identified 1,114 Farm purchases (recorded fees NGN 5,570,000), 1,113
linked account rows, 1,018 sequential 770010-prefixed pool entries and 1,098
new trader identities. These amounts are database entries, not verified receipts.

Database permissions allowed unrestricted public-role access to purchases,
accounts and pool records. Trader-table RLS was disabled. Automated anonymous
requests were observed, but the inspected failed requests do not identify the
successful insertion path or the responsible person.

## Evidence and quarantine

The owner-authorized `owner_authorized_farm_incident_quarantine` migration saved
the original affected rows in the non-public `incident_quarantine.records`
table. Public/anon/authenticated have no access to this schema. It rejected
scope changes involving older identities or additional legitimate purchases.
Only exact Farm aliases and their linked records were changed. Purchases were
rejected and excluded from revenue, accounts and pool entries archived, and fake
trader identities made inactive. No broker commands were issued. No fake-linked
payouts were found. Receiving banks remained unchanged.

## Server repair

- All backend SDK and legacy REST database operations use the configured private
  service credential. A missing private credential stops startup. The browser's
  public notification credential remains separate and sanitized.
- Session signing no longer falls back to the public database credential or a
  built-in constant. Existing sessions must sign in again on deployment.
- Built-in default administrator credential shortcuts were removed. Explicitly
  configured bootstrap credentials and normal active staff authentication remain.
- Receiving-account writes require live staff authentication and the settings
  permission. Previously unclassified lifecycle, trader-MT5 and referral-reset
  operations are covered by the existing staff gate.

Validation: 164 isolated security, staff, database transport, finance, sales,
reset, payout-quote and delivery tests passed. A separate community test module
could not import because Pillow is missing in the local virtual environment;
the production requirements already include Pillow. Compilation and whitespace
checks with CRLF-aware settings passed. No test sends live financial mutations.

Database grants must only be restricted after the private-credential server
revision is live. Verify public denial and privileged business reads after the
restriction; API health alone is insufficient. Do not restore permissive grants
as a response to an unrelated application error.

Unresolved: actor and exact intrusion path, extent of historical data access,
and owner/staff/broker credential rotation. Never claim recurrence is impossible.
