Admin startup transfer reduction — 8 December2026

Production access logs show /admin_bootstrap response bodies17.9–18.46MB, taking roughly4–5sec in the handler before mobile transfer/parsing. Requirements do not install flask-compress, so the optional import in app.py does not ensure JSON compression. The payload duplicates trader, account, purchase and other arrays under many legacy names.

A read-only after-response hook, installed by panel delivery, supports compact=1 on successful JSON /admin_bootstrap responses. It omits only known alias fields that exactly equal their retained canonical field; differing records are preserved. Current hosted clients request compact=1 through the existing authenticated api helper. Legacy clients retain every alias. Both responses now support standard negotiated gzip with the Python standard library. No financial source rows, amounts, payment proofs, history, or authentication behavior change. No dependency installation or cPanel upload required.

Tests cover exact canonical records and proofs, differing alias retention, legacy compatibility, gzip round-trip, encoding refusal, route scope, hosted delivery and actual admin session/module restoration. Live authenticated response size after rollout still requires an actual admin request; do not claim a measured real production reduction before logs provide it.
