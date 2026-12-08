Referral payout alerts — 8 December 2026

The hosted admin bundle checks /admin/referral-payout-alerts every 30 seconds while the dashboard tab is visible, on return to the tab, and after authentication changes. Staff with Affiliates view access see a pending count beside Affiliates, an initial outstanding-request message, and a new-request message with a review button. Dismissed requests are remembered for the current page lifetime; a full reload intentionally reminds staff of outstanding requests. Review opens Affiliates. Approval/payment remain manual actions.

The authenticated, access-controlled endpoint combines current trader referral and legacy affiliate pending requests. Exact database counts are independent of the twenty newest summary records returned. Only request ID, trader/partner name, amount, source and creation time are returned. No bank details, email addresses, credentials or financial mutations are involved. Failures return 503; the UI retains and labels the last verified count. Logout clears alerts; responses from previous sessions are discarded.

This is an in-app alert while the admin dashboard is open; no email, push notification, sound, or closed-browser delivery is configured. Requests already under approved/processing review do not count as newly pending.

Validation: 49 backend/access/delivery tests and both Playwright component tests passed. Browser coverage includes cross-module display, review navigation, deduplication, escaped text, failure retention, resolved count and logout. Existing payout table refresh and review behavior remain covered.
