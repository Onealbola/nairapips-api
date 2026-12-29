"""Deliver the existing public login UIs when cPanel assets are unavailable.

Financial APIs retain authentication; referral POST handoff accepts only a verified session.
"""
from pathlib import Path
from flask import send_file, make_response, request
import json

RELEASE='organised-mobile-panels-2026-11-17'

def register_panel_delivery(app, root=None, verify_trader=None):
    from admin_transfer import install as install_admin_transfer
    install_admin_transfer(app)
    assets=Path(root) if root else Path(__file__).resolve().parent/'website-downloads'
    @app.get('/public/nairapips-gold-architecture.png')
    def luxury_architecture_asset():
        return send_file(assets/'nairapips-gold-architecture.png',mimetype='image/png',max_age=86400)

    @app.get('/public/nairapips-luxury-concept.png')
    def luxury_concept_image():
        response=send_file(assets/'nairapips-luxury-concept.png',mimetype='image/png',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Content-Type-Options']='nosniff'
        return response

    @app.get('/design-preview/luxury')
    def luxury_concept_view():
        response=make_response('<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><title>NairaPips — Luxury concept</title><style>body{margin:0;background:#080806;color:#f6e9bc;font:16px/1.5 system-ui}header{display:flex;gap:20px;justify-content:space-between;align-items:center;padding:16px 24px;border-bottom:1px solid #705929}a{color:#ffe29a}main{max-width:1536px;margin:auto}img{display:block;width:100%;height:auto}p{margin:16px 24px;color:#c9c1ad}@media(max-width:600px){header{align-items:start;flex-direction:column;gap:6px}}</style></head><body><header><strong>NAIRAPIPS · Luxury concept</strong><a href="/public/nairapips-luxury-concept.png" target="_blank" rel="noopener">Open full-size image ↗</a></header><main><img src="/public/nairapips-luxury-concept.png" alt="NairaPips luxury design concept: polished gold architecture, black panels and a premium account selector"><p>Visual concept only. Your live website and business settings have not changed.</p></main></body></html>')
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Robots-Tag']='noindex, nofollow'
        return response

    @app.get('/public/community-workspace.js')
    def community_workspace_script():
        response=make_response((assets/'admin-transfer.js').read_text()+'\n'+(assets/'admin-session-boot.js').read_text()+'\n'+(assets/'admin-layout.js').read_text()+'\n'+(assets/'sales-live-finance.js').read_text()+'\n'+(assets/'referral-payout-admin.js').read_text()+'\n'+(assets/'admin-foreground-reads.js').read_text()+'\n'+(assets/'business-overview.js').read_text()+'\n'+(assets/'community.js').read_text()+'\n'+(assets/'payout-cycle-verification.js').read_text()+'\n'+(assets/'purchase-security-hold.js').read_text());response.mimetype='application/javascript'
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Content-Type-Options']='nosniff'
        return response

    @app.get('/public/community-client.js')
    def community_realtime_client():
        return send_file(assets/'community-client.js',mimetype='application/javascript',max_age=86400)

    @app.get('/public/trader-catalogue.js')
    def trader_catalogue_script():
        r=make_response((assets/'account-plan-selector.js').read_text()+'\n'+(assets/'trader-catalog-sync.js').read_text()+'\n'+(assets/'account-reporting.js').read_text()+'\n'+(assets/'private-offer-scope.js').read_text()+'\n'+(assets/'reset-journey-scope.js').read_text()+'\n'+(assets/'payout-profit-target.js').read_text()+'\n'+(assets/'included-open-cycles.js').read_text()+'\n'+(assets/'checkout-terms.js').read_text()+'\n'+(assets/'dashboard-account-state.js').read_text()+'\n'+(assets/'reset-price-availability.js').read_text()+'\n'+(assets/'reset-activities.js').read_text()+'\n'+(assets/'market-strip.js').read_text()+'\n'+(assets/'community.js').read_text()+'\n'+(assets/'account-rows.js').read_text()+'\n'+(assets/'payout-interaction.js').read_text()+'\n'+(assets/'transaction-auth.js').read_text()+'\n'+(assets/'trader-navigation.js').read_text()+'\n'+(assets/'trader-policy-rules.js').read_text());r.mimetype='application/javascript'
        r.headers['Cache-Control']='no-store, max-age=0'
        r.headers['X-Content-Type-Options']='nosniff'
        return r

    @app.get('/downloads/trader-catalogue-page.html')
    def trader_catalogue_download():
        return send_file(assets/'trader_clean.html',mimetype='text/html',as_attachment=True,download_name='trader_clean.html',conditional=False,etag=False,max_age=0)

    @app.get('/public/landing-catalogue.js')
    def landing_catalogue_script():
        from landing_bundle import build_landing_bundle
        r=make_response(build_landing_bundle(assets));r.mimetype='application/javascript'
        r.headers['Cache-Control']='no-store, max-age=0'
        r.headers['X-Content-Type-Options']='nosniff'
        return r

    @app.get('/downloads/repair-plan-editing.sql')
    def plan_editing_database_repair():
        return send_file(Path(__file__).resolve().parent/'migrations'/'20261105_fix_text_plan_share.sql',mimetype='text/plain',as_attachment=True,download_name='NairaPips-Repair-Plan-Editing.sql',conditional=False,etag=False,max_age=0)

    @app.get('/downloads/rule-history-check.zip')
    def rule_history_check_download():
        response=send_file(assets/'nairapips-rule-history-check.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-Rule-History-Check.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Content-Type-Options']='nosniff'
        return response

    @app.get('/downloads/operations-withdrawal-update.zip')
    def operations_withdrawal_download():
        response=send_file(assets/'nairapips-operations-withdrawal-update.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-Operations-Withdrawal-Update.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/luxury-landing-update.zip')
    def luxury_landing_update_download():
        response=send_file(assets/'nairapips-luxury-landing-update.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-Luxury-Landing-Update.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/landing-recovery.zip')
    def landing_recovery_download():
        response=send_file(assets/'nairapips-landing-recovery.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-Landing-Recovery.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/complete-catalogue-update.zip')
    def complete_catalogue_update():
        return send_file(assets/'nairapips-complete-catalogue-update.zip',mimetype='application/zip',as_attachment=True,download_name='NairaPips-Complete-Catalogue-Update.zip',conditional=False,etag=False,max_age=0)

    @app.get('/downloads/catalogue-sync-update.zip')
    def catalogue_sync_update_archive():
        response=send_file(assets/'nairapips-catalogue-sync.zip',mimetype='application/zip',
            as_attachment=True,download_name='NairaPips-Trader-Catalogue-Update.zip',
            conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Content-Type-Options']='nosniff'
        return response

    @app.get('/downloads/operations-recovery.py')
    def operations_recovery_download():
        response=send_file(assets/'nairapips-operations-recovery.py',mimetype='text/plain',as_attachment=True,
            download_name='nairapips-operations-recovery.py',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-supervisor-repair.zip')
    def dd_supervisor_repair_download():
        response=send_file(assets/'nairapips-dd-supervisor-repair.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-DD-Supervisor-Repair.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/open-one-phase-cycles.sql')
    def open_one_phase_cycles_upgrade_sql():
        return 'Withdrawn: plan changes apply to new purchases only.', 410

    @app.get('/downloads/restore-existing-purchase-cycles.sql')
    def restore_existing_purchase_cycles_sql():
        response=send_file(Path(__file__).resolve().parent/'migrations'/'20261117_restore_existing_purchase_cycles.sql',mimetype='text/plain',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/unused-account-recovery.py')
    def unused_account_recovery_module():
        response=send_file(Path(__file__).resolve().parent/'unused_account_recovery.py',mimetype='text/plain',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/unused-account-recovery.ps1')
    def unused_account_recovery_installer():
        response=send_file(assets/'unused-account-recovery.ps1',mimetype='text/plain',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-history-session.ps1')
    def dd_history_session_download():
        response=send_file(assets/'nairapips-dd-history-session.ps1',mimetype='text/plain',as_attachment=True,download_name='NairaPips-DD-History-Session.ps1',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-timing-audit.ps1')
    def dd_timing_audit_download():
        response=send_file(assets/'nairapips-dd-timing-audit.ps1',mimetype='text/plain',as_attachment=True,download_name='NairaPips-DD-Timing-Audit.ps1',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-isolated-audit.ps1')
    def dd_isolated_audit_download():
        response=send_file(assets/'nairapips-dd-isolated-audit.ps1',mimetype='text/plain',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-reviewed-recovery.ps1')
    def dd_reviewed_recovery_download():
        response=send_file(assets/'nairapips-dd-reviewed-recovery.ps1',mimetype='text/plain',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-reviewed-recovery-486509777.ps1')
    def dd_reviewed_recovery_486509777_download():
        response=send_file(assets/'nairapips-dd-reviewed-recovery-486509777.ps1',mimetype='text/plain',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-daily-audit.ps1')
    def dd_daily_audit_download():
        response=send_file(assets/'nairapips-dd-daily-audit.ps1',mimetype='text/plain',as_attachment=True,download_name='NairaPips-DD-Daily-Audit.ps1',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-daily-history.ps1')
    def dd_daily_history_download():
        response=send_file(assets/'nairapips-dd-daily-history.ps1',mimetype='text/plain',as_attachment=True,download_name='NairaPips-DD-Daily-History.ps1',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/dd-login-retry.ps1')
    def dd_login_retry_download():
        response=send_file(assets/'nairapips-dd-login-retry.ps1',mimetype='text/plain',as_attachment=True,download_name='NairaPips-DD-Login-Retry.ps1',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/python311-library-recovery.zip')
    def python311_library_recovery():
        response=send_file(assets/'nairapips-python311-library-recovery.zip',mimetype='application/zip',as_attachment=True,download_name='NairaPips-Python311-Library-Recovery.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/static-trailing-dd-update.zip')
    def static_trailing_dd_update():
        response=send_file(assets/'nairapips-static-trailing-dd-update.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-Static-Trailing-DD-Update.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/business-email-update.zip')
    def business_email_update_archive():
        response=send_file(assets/'nairapips-business-email-update.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-Business-Email-Update.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/private-offers-update.zip')
    def private_offers_update_archive():
        response=send_file(assets/'nairapips-admin-small.zip',mimetype='application/zip',as_attachment=True,
            download_name='NairaPips-Private-Offers-Update.zip',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        return response

    @app.get('/downloads/mobile-panels-update.zip')
    def mobile_panels_update_archive():
        return mobile_archive('nairapips-mobile-update.zip','NairaPips-Mobile-Panels-Update.zip')

    @app.get('/downloads/community-admin.zip')
    def community_admin_archive():
        return mobile_archive('nairapips-staff-access.zip','NairaPips-Community-Admin.zip')

    @app.get('/downloads/market-strip-admin.zip')
    def market_strip_admin_archive():
        return mobile_archive('nairapips-staff-access.zip','NairaPips-Market-Strip-Admin.zip')

    @app.get('/downloads/staff-access-update.zip')
    def staff_access_update_archive():
        return mobile_archive('nairapips-staff-access.zip','NairaPips-Staff-Access-Update.zip')

    @app.get('/downloads/mobile-admin-update.zip')
    def mobile_admin_update_archive():
        return mobile_archive('nairapips-admin-mobile.zip','NairaPips-Admin-Mobile-Layout-Fix.zip')

    @app.get('/downloads/mobile-trader-update.zip')
    def mobile_trader_update_archive():
        return mobile_archive('nairapips-trader-mobile.zip','NairaPips-Trader-Mobile-Card-Fix.zip')

    def mobile_archive(filename,download_name):
        response=send_file(assets/filename,mimetype='application/zip',as_attachment=True,
            download_name=download_name,conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Content-Type-Options']='nosniff'
        return response

    @app.get('/downloads/sales-outcomes-update.zip')
    def sales_outcomes_update_archive():
        response=send_file(assets/'nairapips-admin-small.zip',mimetype='application/zip',
            as_attachment=True,download_name='NairaPips-Sales-Outcomes-Update.zip',
            conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Content-Type-Options']='nosniff'
        return response

    def deliver(name):
        response=send_file(assets/name,mimetype='text/html',conditional=False,etag=False,max_age=0)
        response.headers['Cache-Control']='no-store, max-age=0'
        response.headers['X-Content-Type-Options']='nosniff'
        response.headers['X-NairaPips-Panel-Release']=RELEASE
        return response
    @app.get('/control-panel')
    @app.get('/admin/admin_clean.html')
    def hosted_admin_login():
        return deliver('admin_clean_cpanel.html')
    @app.get('/dashboard/')
    @app.get('/dashboard/index.html')
    def hosted_trader_entry():
        return deliver('trader_entry_redirect.html')
    @app.get('/dashboard/register.html')
    def hosted_trader_registration():
        return deliver('trader_login.html')
    @app.get('/dashboard/trader_clean.html')
    def hosted_trader_login():
        return deliver('trader_clean.html')

    @app.route('/dashboard/referral.html', methods=['GET', 'POST'])
    def hosted_referral_portal():
        if request.method == 'GET':
            return deliver('referral.html')
        tid = str(request.form.get('trader_id') or '').strip()
        token = str(request.form.get('auth_token') or '').strip()
        try:
            valid = bool(request.headers.get('Origin') in {'https://nairapips.com', 'https://www.nairapips.com', 'https://nairapips-api.onrender.com'} and tid and token and verify_trader and verify_trader(token, tid))
        except Exception:
            valid = False
        if not valid:
            response = make_response('<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><title>Sign in required</title><p>Your session has expired. Please sign in again to open Referrals.</p><a href="https://nairapips.com/dashboard/trader_clean.html?mode=login">Return to trader login</a>', 401)
        else:
            # Token stays in the HTTPS POST body and this private response,
            # never in a URL, redirect, cookie or shared cache.
            session = json.dumps({'trader': {'id': tid}, 'token': token, 'url': '/trader_bootstrap?trader_id=' + tid}, separators=(',', ':')).replace('<', chr(92) + 'u003c')
            boot = '<script>window.NP_REFERRAL_HANDOFF=' + session + ';try{sessionStorage.setItem("np_trader",JSON.stringify(window.NP_REFERRAL_HANDOFF))}catch(_error){}</script>'
            html = (assets/'referral.html').read_text().replace('<head>', '<head>' + boot, 1)
            response = make_response(html)
            response.mimetype = 'text/html'
        response.headers['Cache-Control'] = 'no-store, max-age=0'
        response.headers['Referrer-Policy'] = 'no-referrer'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        return response
