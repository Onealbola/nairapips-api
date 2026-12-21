"""Narrow authenticated monitoring transport; never expose database credentials."""
import hmac
import ipaddress
import os
import re
import threading
from flask import Response, jsonify, request

PREFIX = '/internal/monitoring/rest/v1/'
READ_TABLES = frozenset({
    'traders', 'trader_accounts', 'challenge_purchases', 'challenge_plans', 'mt5_pool',
    'monitoring_registry', 'monitoring_registry_events', 'monitoring_events',
    'monitoring_snapshots', 'trader_trades', 'payouts', 'lifecycle_events',
    'np_monitoring_pointer_gap_health', 'np_live_account_state_health',
    'np_live_account_state', 'np_package_contracts', 'package_studio_private_settings',
})
INSERT_TABLES = frozenset({'monitoring_events', 'monitoring_snapshots',
                          'trader_trades', 'lifecycle_events', 'monitoring_alerts',
                          'alerts', 'account_alerts', 'admin_alerts', 'package_studio_private_settings'})
PATCH_TABLES = frozenset({'traders', 'trader_accounts', 'mt5_pool', 'monitoring_registry',
                         'package_studio_private_settings'})
RPCS = frozenset({'rpc/np_monitoring_registry_read', 'rpc/np_monitoring_retire'})
PRIVATE_READ_KEYS = frozenset({'plan_risk_controls_runtime_v1', 'balance_percent_trailing_runtime_v1'})
JOURNAL = re.compile(r'^equity_drawdown_v1:[0-9a-fA-F-]{36}$')
EXACT_ID = re.compile(r'^eq\.[0-9a-fA-F-]{36}$')


def private_key_allowed(key):
    return key in PRIVATE_READ_KEYS or bool(JOURNAL.fullmatch(key))


def register_monitoring_gateway(app, runtime):
    # Two concurrent upstream calls at most, retaining capacity for business UI.
    slots = threading.BoundedSemaphore(2)
    from trader_access_security import client_ip, TRUSTED_DEFAULT
    networks = tuple(ipaddress.ip_network(n) for n in TRUSTED_DEFAULT.split(','))
    fleet = {str(ipaddress.ip_address(n.strip())) for n in
             os.getenv('NP_LEGACY_FLEET_IPS', '163.5.178.142').split(',') if n.strip()}
    protected_legacy = frozenset({'/traders_raw', '/monitorable_accounts',
        '/np_unified_mt5_sync', '/system_sync_mt5_assignments', '/admin/np_unified_mt5_sync',
        '/dashboard/np_unified_mt5_sync', '/sync_trades', '/monitoring_snapshot',
        '/disable_mt5_access', '/account_intelligence_scan'})

    def fail(message, status):
        response = jsonify(code='MONITORING_ACCESS', message=message, details=None, hint=None)
        response.status_code = status
        response.headers['Cache-Control'] = 'no-store, private'
        return response

    def legacy_access():
        if request.method == 'OPTIONS' or request.path not in protected_legacy:
            return None
        expected = os.environ.get('NP_EQUITY_TRAILING_INGEST_KEY') or os.environ.get('NP_LIVE_STATE_INGEST_KEY') or ''
        supplied = request.headers.get('X-NP-Trailing-Key') or request.headers.get('X-NP-Live-Key') or ''
        if expected and supplied and hmac.compare_digest(expected.encode(), supplied.encode()):
            return None
        peer, _ = client_ip(request.remote_addr, request.headers.get('X-Forwarded-For'), networks)
        if peer in fleet:
            return None
        if request.headers.get('Authorization', '').lower().startswith('bearer '):
            require = runtime.get('_require_admin')
            if require:
                _, error = require()
                return error
        return fail('Monitoring authentication is required', 401)

    # Reject before legacy heartbeat hooks can perform any background work.
    app.before_request_funcs.setdefault(None, []).insert(0, legacy_access)

    @app.route(PREFIX + '<path:resource>', methods=['GET', 'HEAD', 'POST', 'PATCH', 'DELETE'])
    def monitoring_gateway(resource):
        expected = os.environ.get('NP_EQUITY_TRAILING_INGEST_KEY') or os.environ.get('NP_LIVE_STATE_INGEST_KEY') or ''
        auth = request.headers.get('Authorization', '')
        supplied = auth[7:] if auth.lower().startswith('bearer ') else ''
        if not expected or not supplied or not hmac.compare_digest(expected.encode(), supplied.encode()):
            return fail('Monitoring authentication is required', 401)
        method = request.method
        allowed = ((method in {'GET', 'HEAD'} and resource in READ_TABLES)
                   or (method == 'POST' and resource in INSERT_TABLES | RPCS)
                   or (method == 'PATCH' and resource in PATCH_TABLES))
        if not allowed:
            return fail('This monitoring operation is not allowed', 403)
        if len(request.query_string) > 24000 or (request.content_length or 0) > 2 * 1024 * 1024:
            return fail('Monitoring request is too large', 413)
        body = request.get_json(silent=True) if method in {'POST', 'PATCH'} else None
        if method in {'POST', 'PATCH'} and not isinstance(body, (dict, list)):
            return fail('A monitoring payload is required', 400)
        if method == 'PATCH' and resource != 'package_studio_private_settings':
            identity = 'trader_account_id' if resource == 'monitoring_registry' else 'id'
            if not EXACT_ID.fullmatch(request.args.get(identity, '')):
                return fail('An exact monitoring record is required', 403)
            # Monitoring must not change commercial ownership, credentials or prices.
            forbidden = {'id', 'trader_id', 'purchase_id', 'mt5_pool_id', 'password',
                         'password_hash', 'email', 'phone', 'role', 'permissions',
                         'account_size',
                         'start_balance', 'package_contract_id', 'package_rules_hash',
                         'fee', 'final_fee', 'amount_due', 'payment_status'}
            if resource == 'mt5_pool' and (not isinstance(body, dict) or body.get('status') != 'recalled_hold' or any(body.get(k) is not None for k in ('assigned_trader_id','assigned_trader_name','assigned_email','trader_account_id'))):
                return fail('Only an exact recalled pool hold is allowed',403)
            if not isinstance(body, dict) or forbidden.intersection(body):
                return fail('Monitoring cannot change identity or commercial records', 403)
        if resource == 'package_studio_private_settings':
            key = request.args.get('key', '')
            if method in {'GET', 'HEAD', 'PATCH'}:
                if not key.startswith('eq.') or not private_key_allowed(key[3:]):
                    return fail('An exact monitoring journal is required', 403)
            if method == 'POST' and (not isinstance(body, dict) or not private_key_allowed(str(body.get('key') or ''))):
                return fail('Only monitoring journals may be written', 403)
            if method == 'PATCH' and (not isinstance(body, dict) or set(body) - {'value', 'updated_at', 'updated_by'}):
                return fail('Journal identity cannot be changed', 403)
        if resource == 'rpc/np_monitoring_registry_read' and body != {}:
            return fail('Registry reads do not accept arguments', 400)
        if not slots.acquire(blocking=False):
            response = fail('Monitoring transport is busy; retry the observation', 503)
            response.headers['Retry-After'] = '1'
            return response
        try:
            credential = runtime.get('SUPABASE_SERVICE_ROLE_KEY')
            if not credential:
                return fail('Monitoring storage is unavailable', 503)
            headers = {'apikey': credential, 'Authorization': 'Bearer ' + credential,
                       'Accept': 'application/json'}
            if request.headers.get('Prefer'):
                headers['Prefer'] = request.headers['Prefer']
            if request.headers.get('Range'):
                headers['Range'] = request.headers['Range']
            if request.headers.get('Range-Unit'):
                headers['Range-Unit'] = request.headers['Range-Unit']
            upstream = runtime['requests'].request(method,
                runtime['SUPABASE_URL'].rstrip('/') + '/rest/v1/' + resource,
                headers=headers, params=list(request.args.items(multi=True)),
                json=body, timeout=(2, 5), allow_redirects=False)
            if upstream.status_code >= 300:
                # Preserve schema-adaptation errors without logging failing-row data.
                message = ''
                try:
                    original = str(upstream.json().get('message') or '')
                    missing = re.search(r"Could not find the '([A-Za-z_][A-Za-z0-9_]*)' column", original)
                    if missing:
                        message = "Could not find the '%s' column" % missing.group(1)
                except Exception:
                    pass
                return fail(message or 'Monitoring storage request was not completed', upstream.status_code if upstream.status_code < 500 else 503)
            content = upstream.content
            if resource == 'traders' and method == 'GET':
                rows = upstream.json()
                if isinstance(rows, list):
                    import json
                    content = json.dumps([{k: v for k, v in row.items()
                        if k not in {'password', 'password_hash', 'golden_ticket'}} for row in rows]).encode()
            response = Response(content, status=upstream.status_code, content_type='application/json')
            for header in ('Content-Range', 'Range-Unit', 'Preference-Applied'):
                if upstream.headers.get(header):
                    response.headers[header] = upstream.headers[header]
            response.headers['Cache-Control'] = 'no-store, private'
            return response
        except Exception:
            return fail('Monitoring storage is temporarily unavailable', 503)
        finally:
            slots.release()
