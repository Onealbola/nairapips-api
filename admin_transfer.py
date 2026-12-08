"""Reduce redundant admin bootstrap bytes without dropping canonical records."""
import gzip
from flask import request

ALIASES={
 'data':'traders','users':'traders','users_list':'traders','all_traders':'traders','traders_list':'traders',
 'trader_accounts':'accounts','all_accounts':'accounts','trader_accounts_list':'accounts',
 'challenge_purchases':'purchases','all_purchases':'purchases','purchases_list':'purchases',
 'all_payouts':'payouts','payouts_list':'payouts','all_mt5':'mt5_pool',
 'challenge_plans':'plans','all_plans':'plans','plans_list':'plans',
 'announcements_list':'announcements','events_list':'monitoring_events','events':'monitoring_events',
 'tickets':'support_tickets','open_tickets':'support_tickets','tickets_list':'support_tickets',
 'mt5_available':'available_mt5','phase_assignment_queue':'assignment_queue',
 'trades':'trader_trades','snapshots':'monitoring_snapshots',
}

def install(app):
    @app.after_request
    def compact_admin_transfer(response):
        if request.path not in {'/admin_bootstrap','/admin/finance_source'} or response.status_code!=200 or not response.is_json or response.headers.get('Content-Encoding'):return response
        if request.path=='/admin_bootstrap' and request.args.get('compact')=='1':
            payload=response.get_json()
            if isinstance(payload,dict):
                # Only exact aliases may be omitted; unique rows remain intact.
                for alias,canonical in ALIASES.items():
                    if canonical in payload and alias in payload and payload[alias]==payload[canonical]:payload.pop(alias)
                response.set_data(app.json.dumps(payload))
                response.headers['X-NP-Bootstrap-Transfer']='compact-v1'
        raw=response.get_data()
        if len(raw)>1000 and request.accept_encodings['gzip']>0:
            response.set_data(gzip.compress(raw,compresslevel=4))
            response.headers['Content-Encoding']='gzip'
        response.headers['Cache-Control']='no-store'
        response.vary.add('Accept-Encoding')
        return response
