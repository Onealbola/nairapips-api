## Shared trader payout interaction repair

Multiple traders reported an unresponsive payout button, including Nwaogbo Precious Oluchi and Ugwu Chiamaka Hope. Both have active funded renewal accounts, and neither had an open request at investigation. No customer payout was created or approved during this work.

Shared UI findings: validation disables the submit button while details are incomplete, so tapping cannot explain the failure; browser autofill may not emit the input event needed to re-enable it; background renderApp calls recreate payout inputs without preserving entered values; create_payout fetch had no deadline. Money formatting rounds to whole naira although the verified payout can include kobo.

`payout-interaction.js` is delivered last through the existing no-store trader-catalogue.js loader, covering the deployed cPanel trader page without an HTML upload. Invalid forms remain tappable and show their existing validation message, while server schedule, target, account, amount and open-request checks remain unchanged. Background refresh preserves fields only for the same trader/token/exact account; no bank details are persisted in storage. The amount label shows the exact two-decimal maximum.

The existing submission function and authenticated POST remain in use. The UI prevents repeat taps during submission, checks the exact-account receipt, imposes a 20-second network deadline, and blocks automatic retries of ambiguous failures. It tells the trader to check payout history/contact Admin when confirmation is uncertain. HTTP rule rejections remain visible. Old-session responses are rejected before they can update the current session.

Validation: 26 backend live-quote tests, existing dashboard and target/schedule checks, 13 hosted-delivery tests. Mocked Chromium tests run the actual trader HTML renderPayouts, validatePayoutForm and submitPayout with a mobile viewport. They cover missing fields, real input/autofill, refresh during editing/submission, exact cents, paid-account isolation, one POST, server rejection, invalid confirmation, timeout, and owner isolation. All requests are intercepted; no real customer requests or payments are submitted by tests.

This repairs the reproduced shared interaction failures. It does not assert that every individual complaint had the same cause. Traders with an already-open page must refresh once to load the updated shared script.
