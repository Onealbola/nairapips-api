"""Exact incident containment and authenticated customer transaction boundaries."""
from functools import wraps
import threading
import time
from flask import jsonify, request

# Reversible incident holds, backed by private database transaction guards.
# These identities were created on the incident date and linked to held evidence.
HELD_IDS = frozenset({'96bb2ba6-1011-4f12-b5ce-ec864be436ae',
                      '5f390c47-055e-49ba-87ce-0da3686384d9'})
HELD_EMAILS = frozenset({'plainpaul109@gmail.com', '8t7cv5lvki@euploading.com'})
CUSTOMER_TRANSACTIONS = frozenset({'/create_challenge_purchase', '/create_payout',
                                  '/trader/package_checkout', '/np2_referral/payout_request',
                                  '/request_affiliate_payout'})


def held_email(value):
    value = str(value or '').strip().lower()
    local, sep, domain = value.partition('@')
    if sep and domain in {'gmail.com', 'googlemail.com'}:
        value = local.split('+', 1)[0].replace('.', '') + '@gmail.com'
    return value in HELD_EMAILS


def install(app, runtime):
    original = runtime['_trader_id_from_auth_token']
    log_lock = threading.Lock()
    last_log = {}

    @wraps(original)
    def active_trader(token):
        identity = original(token)
        return '' if str(identity) in HELD_IDS else identity

    runtime['_trader_id_from_auth_token'] = active_trader

    def deny(message, status, code):
        # Rate-limited server evidence, without tokens, receipts or customer data.
        now = time.monotonic()
        with log_lock:
            key = (code, request.path)
            emit = now - last_log.get(key, -60) >= 60
            if emit:
                last_log[key] = now
        if emit:
            app.logger.warning('Transaction security denied code=%s path=%s', code, request.path)
        response = jsonify(success=False, error=message, code=code, operation_started=False)
        response.status_code = status
        response.headers['Cache-Control'] = 'no-store'
        return response

    def gate():
        if request.method == 'OPTIONS':
            return None
        token = runtime['_request_trader_auth_token']()
        identity = str(original(token) or '') if token else ''
        body = request.get_json(silent=True) if request.method == 'POST' else None
        body = body if isinstance(body, dict) else {}
        path = request.path.rstrip('/')
        if identity in HELD_IDS:
            return deny('This profile is under security review. Contact NairaPips support.',
                        403, 'PROFILE_SECURITY_REVIEW')
        if path in CUSTOMER_TRANSACTIONS or path in {'/login_trader', '/register_trader'}:
            if (str(body.get('trader_id') or '') in HELD_IDS or
                    any(held_email(body.get(k)) for k in ('email', 'lookup', 'identifier'))):
                return deny('This profile is under security review. Contact NairaPips support.',
                            403, 'PROFILE_SECURITY_REVIEW')
        if request.method == 'POST' and path in CUSTOMER_TRANSACTIONS:
            requested = str(body.get('trader_id') or '').strip()
            authenticated, error = runtime['_authenticated_trader_id_for_request'](requested or None)
            if error or not authenticated:
                return deny('Please sign in again before submitting this request.',
                            401, 'TRADER_AUTHENTICATION_REQUIRED')
            # Downstream legacy handlers resolve the same verified owner. Client
            # email/phone fields never substitute for authentication.
            body['trader_id'] = authenticated
            if path == '/request_affiliate_payout':
                try:
                    code = runtime['_aff_code'](body.get('partner_code') or body.get('code') or body.get('affiliate_code'))
                    partner = runtime['_aff_get_partner_by_code'](code) or runtime['_aff_get_code'](code)
                    owner = runtime['_aff_owner_identity'](partner or {})
                    trader = runtime['get_trader_by_id'](authenticated) or {}
                    email = runtime['_aff_norm_email'](trader.get('canonical_email') or trader.get('email'))
                    phone = runtime['_aff_norm_phone'](trader.get('canonical_phone') or trader.get('phone'))
                    matches = ((owner.get('email') and email == owner['email']) or
                               (owner.get('phone') and phone == owner['phone']))
                except Exception:
                    return deny('Affiliate ownership could not be verified. Please try again.',
                                503, 'AFFILIATE_OWNERSHIP_UNAVAILABLE')
                if not matches:
                    return deny('This affiliate account does not belong to your signed-in profile.',
                                403, 'AFFILIATE_OWNER_MISMATCH')
        return None

    # Run before catalogue/database work; do not change staff or fleet auth.
    app.before_request_funcs.setdefault(None, []).insert(0, gate)
