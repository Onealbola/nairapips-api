# NairaPips Community

The existing signed trader/staff sessions remain authoritative. `community_api.py`
verifies the current trader or live staff access on every request. The shared
client reads `SESSION.auth_token` on the trader page and `SESSION.token` on
the admin page; these session fields must not be treated as interchangeable. The isolated
`np_chat_*` tables never modify trading, account, purchase or payment records.

## Live delivery and privacy

Supabase Postgres Changes pushes notification counters from `np_chat_signals` over
WebSockets. These records contain only a public room UUID or the generic
`private-support`/`rooms` key, a random version and a timestamp. They contain no
messages, names, private room IDs or files. Clients fetch actual content through
the authenticated API. Bursts are batched at 220ms; reconnect and foreground events
catch up from saved history. A visibly degraded connection uses a ten-second
fallback, and the thirty-second heartbeat checks for missed updates.

All other community tables have RLS enabled and no browser grants/policies.
`np_chat_command` is SECURITY INVOKER and executable only by `service_role`.
It receives its actor from the server, never from a caller-supplied identity.
SQL commands check conversation scope, visibility, member status and write/manage
permissions. Short chat calls have one protected admission slot within the existing worker
budget (five ordinary + one chat + two reserved business slots on the current
worker). Login/readiness threads remain reserved. Uploads use ordinary capacity
and a separate single-upload semaphore. Live sockets do not occupy API threads.
The browser retries at most three times only when a recognised busy response
explicitly states `operation_started:false`; ambiguous writes are never
automatically repeated. History errors from an older room cannot overwrite the
current room, and an unverified history response is never labelled an empty room.

Private attachments use `np-community-private`, a nonpublic bucket. An additional
RESTRICTIVE storage policy excludes this bucket from existing permissive legacy
policies. The API checks room access before issuing a sixty-second signed link.
Images are decoded, resized and reencoded as WebP; other accepted types are PDF,
UTF-8 TXT and CSV. SVG, executable and HTML uploads are not accepted.

## Experience and controls

- Trader Lounge is the default room, even when Announcements is returned first.
  Announcements remains staff-only, with a clear explanation and Open Trader
  Lounge button for traders. Trading Discussions and Help Desk remain available.
- One private support conversation per trader; visible to that trader and staff
  assigned Community access. Staff must use the Community workspace to reply.
- The file picker lives outside the dashboard root, surviving foreground/polling
  redraws while the native mobile file chooser is open. Selection is bound to the
  original room/session and discarded on identity changes. Upload state survives
  redraws; sending is disabled until the attachment is ready.
- Saved history, earlier-message pagination, full-text search, replies, emoji
  picker, reactions, file/image preview and unread room/navigation counts.
- Community rules accepted before posting. Staff badge comes from verified server
  identity. Failed-send retries keep the same idempotency nonce.
- Owner always has management access. Staff's Community & Private Chat module:
  View reads; Edit posts and replies; Full/Manage also moderates and changes rooms.
- Report and block/unblock; remove own messages; edit own messages for 15 minutes.
- **Manage traders**, next to chat search, provides a searchable, status-filtered
  directory of registered traders (40 per page), including traders who have not
  joined or posted. Only Full/Manage staff and the owner can access it. A
  pre-join suspension creates only the community membership restriction.
- Managers pin/remove, warn, mute (1 minute–7 days), suspend/restore, resolve
  reports and review moderation history. Suspensions affect community only.
- Managers lock a room, turn attachments off or set slow mode (0–300 seconds).
- Global per-member posting cap: 20/minute and at least one second between posts.
  Reaction interval: 500ms. Daily upload cap: 20 files, each <=8MiB; <=3/message.
- Typing expires after eight seconds; online means a heartbeat in the last 90s.

Voice/video, device push notifications and arbitrary trader-to-trader direct
messages are not part of this release. Unread indicators are in-dashboard.

## Deployment and assets

`schema.sql` is a fresh-install schema snapshot, not a command to rerun on an
existing deployment. The Supabase migration history records the initial schema
and forward RPC corrections. `command.sql` is the current RPC definition.
The only published community table is the notification-only signal table.

`community.js` is appended to the existing hosted trader bundle, before
`account-rows.js`, so existing cPanel trader pages receive it on refresh.
`tools/build_community.py` installs a no-store hosted workspace script reference
in both admin editions and calls the existing Market Strip/Staff/compact-admin
builders. After installing this package once, future Community client fixes load
on refresh without another Community ZIP upload. Other admin modules retain
their existing delivery mechanism. The two static Community scripts remain
readable even when database request capacity is occupied. Hosted `/control-panel`
is current immediately; existing cPanel admin requires `/downloads/community-admin.zip`
extracted inside `public_html/admin`.

Admin loads a vendored Supabase JS UMD fallback when the existing client is absent:
`@supabase/supabase-js@2.86.0`, MIT (`SUPABASE_CLIENT_LICENSE`). Source:
https://cdn.jsdelivr.net/npm/@supabase/supabase-js@2.86.0/dist/umd/supabase.js
SHA256: 6c6a807c5c8087d2ea1b3bfac3632b0bedff0a0700ee521a560a1893d364554e.
No server credentials are sent to the browser; the bootstrap only permits an
anon-role JWT or a publishable key as the live notification key.

## Validation

- `tests/test_community_api.py`: original identity binding, fresh roles, input and
  file validation, signed-file scope and secret-key suppression.
- `tests/test_community_browser.js`: two-user simulated live events, emoji,
  replies/reactions, upload/preview, search, idempotent retry, private help,
  report resolution, moderation and mobile layouts.
- `tests/test_community_upload_browser.js`: actual trader HTML, native chooser
  across redraws, a real multipart image, upload/send coordination and room rules.
- `tests/test_community_integration_browser.js`: actual trader bundle and compact
  admin registry, escaping/XSS and viewport checks.
- `tests.sql`: real Postgres transaction rolled back after checking privacy,
  idempotency/rates, message operations, moderation and anonymous storage/RLS.
  Run only as an authorised database test; never replace production identities.
- `tools/check_community_realtime.py`: manual real-network two-socket validation.
  Once CONNECTED appears twice, update the `validation-socket` notification row
  through authorised SQL, then remove that test signal. Never sends chat content.

Mobile attachment transfers use a separate 90-second deadline; ordinary chat
requests keep the 18-second deadline. Supported photos above 256 KiB are resized
on the device to a 1600-pixel longest edge and encoded as WebP where this reduces
transfer size. Server validation, private storage and the 8 MiB limit still apply.
Failed uploads retain the selected file in the current in-memory draft for an
explicit Retry upload. Uploading does not post a message; Send remains separate.
The browser upload test covers a real large photo, verified compressed dimensions,
a response delayed for 19 seconds, and manual retry without automatic posting.

Photos render inline automatically; tap enlarges an image. Visible images are
loaded through the existing authenticated file endpoint, with at most two
preview resolutions at once. A bounded, in-memory session cache reuses signed
links for 45 seconds (their server lifetime is 60 seconds). Own uploads can use
the already selected local preview immediately after Send. Session teardown
clears this cache. No bucket is public and documents retain their file cards.
Community server calls reuse a separate HTTP connection pool per request thread,
avoiding repeated TLS handshakes during identity/reservation/storage/finalisation.

Replying: a visible Reply button and the message menu both select a quoted reply.
A stationary 500 ms press on message text or a photo also selects it; moving more
than 10 pixels, scrolling or cancelling the gesture stops the selection timer.
The selected message stays highlighted across history refreshes, with a named
reply preview and cancel control above the composer. Photo-only replies use the
attachment name in that preview. Tapping a posted quote highlights its original
message when it is present in the loaded history. Posting permissions and the
existing server-validated reply ID remain authoritative.

Forwarding: choose Forward below a message or in its menu, pick one writable
conversation, and confirm. The server copies the authorised original text and
attachments, labels the new message Forwarded, and uses the sender's own verified
identity. Private support messages cannot leave their original private room.
Deleted/blocked sources, inaccessible destinations, mutes, read-only staff,
locks, announcement permissions, slow mode and normal rate/file limits apply.
A fixed nonce makes retries idempotent. Forwarded files receive new room-scoped
records referring to the immutable original object through source_file_id; they
are not uploaded again. Storage cleanup must retain a root object while forwarded
references exist. Existing private file checks still apply in the destination.
`forwarding.sql` is the installed incremental update; `forwarding-tests.sql` and
`forwarding-privacy-tests.sql` use new fixtures inside rolled-back transactions.

The existing admin remote workspace delivery also includes the independent
`admin-layout.js` presentation patch. It scopes purchase-table column/action
widths and horizontal scrolling by the purchase header structure. It does not
change finance reads, totals, approval handlers or any Community functionality.
This delivery lets previously installed cPanel admin pages receive the correction
on a full reload without replacing their local files.

The admin presentation patch now sizes every headed ledger (three or more
columns), including modal ledgers, by its column content instead of applying one
560px minimum to all tables. Account numbers, amounts, dates, badges and buttons
remain unbroken; descriptive columns wrap inside their own space. Two-column
summaries remain as designed. The purchase-specific correction is retained.
Offer Strategies and its rule modal also escape Unicode JSON during their legacy
base64 template rendering, preserving emoji/currency text for existing handlers.
That compatibility wrapper restores native btoa immediately after each renderer.
Verification covers all 34 configured modules, 32 populated ledger header
structures, and the actual purchase/MT5 screens at four viewport widths.

Legacy admin dialogs using showModal(title, html) now receive both their heading
and form, while one-argument showModal(html) calls retain their original behavior.
Narrow modal grids collapse to one column with full-span sections, keeping MT5
and promotion form controls inside the dialog. The audit verifies these entry
forms without submitting or changing any live data.

Sales Outcomes also receives `sales-live-finance.js` through the existing hosted
admin loader. Its Paid Today and payment-date period totals are independent of
the selected sold-date purchase cohort. Each cash total reconciles to unique paid
payment records; the drilldown shows those records. Cohort lifecycle counts and
lifetime payouts remain scoped to the selected purchases and are labeled clearly.
The existing 30-second refresh is retained; returning to the tab or a confirmed
payout response also requests fresh complete records. Failed reads retain the
marked previous snapshot instead of inventing zeros. No payout/approval state is
modified by the reporting code. The read-only model includes excluded-record and
exact-owner checks, explicit-zero amounts and legacy payout_amount fallback.

Admin refresh boot (2026-12-03): the hosted workspace restores the existing saved token before later split scripts issue staff catalog reads; normal UI boot still waits for DOMContentLoaded. Canonical catalog reads now wait for that boot. No token lifetime or backend authorization is changed.

Admin module restore (2026-12-03): the hosted boot script saves the active module in sessionStorage per tab and staff identity, restores it before UI boot, and lets existing navigation permissions choose any required fallback. Sign-out/authentication rejection clears the saved workspace location. Unsaved forms are not persisted.

Admin module URL restore: navigation writes `np_module` with history.replaceState (no page reload). A refresh restores this explicit destination before UI boot even if workspace storage is missing. Existing access checks still determine whether it can open; logout removes the destination.
