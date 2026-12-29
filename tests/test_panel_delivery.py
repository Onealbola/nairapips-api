import unittest,zipfile
from pathlib import Path
from flask import Flask,jsonify
from panel_delivery import register_panel_delivery,RELEASE

class PanelDeliveryTests(unittest.TestCase):
    def test_existing_trader_loader_delivers_payout_interaction_repair(self):
        response=self.client.get('/public/trader-catalogue.js')
        self.assertEqual(response.status_code,200)
        self.assertIn('no-store',response.headers['Cache-Control'])
        self.assertIn(b'payout-interaction-20261216-v1',response.data)
        self.assertIn(b'mobile-navigation-20261222',response.data)
        self.assertIn(b'NP-MANUAL-2026-12-29-v3',response.data)
        self.assertIn(b'Policy &amp; Trading Rules',response.data)
        self.assertGreater(response.data.index(b'payout-interaction-20261216-v1'),response.data.index(b'Payout targets apply'))

    def test_existing_admin_remote_loader_delivers_purchase_layout(self):
        response=self.client.get('/public/community-workspace.js')
        self.assertEqual(response.status_code,200)
        self.assertIn('no-store',response.headers['Cache-Control'])
        self.assertIn(b'NP_ADMIN_PURCHASE_LAYOUT',response.data)
        self.assertIn(b'np-purchase-table',response.data)
        self.assertIn(b'2026-11-30-all-modules',response.data)
        self.assertIn(b'np-admin-ledger',response.data)
        self.assertIn(b'NP_SALES_FINANCE_RELEASE',response.data)
        self.assertIn(b'NP_REFERRAL_PAYOUT_ADMIN',response.data)
        self.assertIn(b'NP_BUSINESS_OVERVIEW_RESILIENCE',response.data)
        self.assertIn(b'NP_ADMIN_FOREGROUND_READS',response.data)
        self.assertLess(response.data.index(b'NP_ADMIN_SESSION_BOOT_RELEASE'),response.data.index(b'NP_ADMIN_PURCHASE_LAYOUT'))
        self.assertIn(b'NP_COMMUNITY_RELEASE',response.data)
        self.assertLess(response.data.index(b'NP_ADMIN_PURCHASE_LAYOUT'),response.data.index(b'NP_COMMUNITY_RELEASE'))

    def test_individual_mobile_downloads_match_builds(self):
        for route,filename in [('staff-access-update.zip','nairapips-staff-access.zip'),('mobile-admin-update.zip','nairapips-admin-mobile.zip'),('mobile-trader-update.zip','nairapips-trader-mobile.zip')]:
            r=self.client.get('/downloads/'+route)
            self.assertEqual(r.status_code,200)
            self.assertEqual(r.mimetype,'application/zip')
            self.assertIn('attachment',r.headers['Content-Disposition'])
            self.assertEqual(r.data,Path('website-downloads',filename).read_bytes())
            self.assertIn('no-store',r.headers['Cache-Control'])
            r.close()

    def test_catalogue_bundle_updates_both_sites_without_replacing_homepage(self):
        import io
        r=self.client.get('/downloads/catalogue-sync-update.zip')
        self.assertEqual(r.status_code,200)
        self.assertIn('attachment',r.headers['Content-Disposition'])
        with zipfile.ZipFile(io.BytesIO(r.data)) as z:
            self.assertIsNone(z.testzip())
            self.assertIn('admin/admin_clean.html',z.namelist())
            self.assertIn('dashboard/trader_clean.html',z.namelist())
            self.assertNotIn('index.html',z.namelist())
            self.assertEqual(z.read('dashboard/trader_clean.html'),Path('website-downloads/trader_clean.html').read_bytes())
        r.close()

    def test_mobile_update_contains_matching_panels_and_assets(self):
        from io import BytesIO
        r=self.client.get('/downloads/mobile-panels-update.zip')
        self.assertEqual(r.status_code,200)
        self.assertEqual(r.mimetype,'application/zip')
        self.assertIn('attachment',r.headers['Content-Disposition'])
        self.assertIn('no-store',r.headers['Cache-Control'])
        with zipfile.ZipFile(BytesIO(r.data)) as z:
            self.assertEqual(z.read('dashboard/trader_clean.html'),Path('website-downloads/trader_clean.html').read_bytes())
            self.assertEqual(z.read('admin/admin_clean.html'),Path('website-downloads/admin_clean_small.html').read_bytes())
            import re
            admin=z.read('admin/admin_clean.html').decode()
            for path in re.findall(r'src="\./(admin-assets/[^"]+)"',admin):
                self.assertGreater(len(z.read('admin/'+path)),0)
            self.assertTrue(all(not p.startswith('/') and '..' not in p.split('/') for p in z.namelist()))
        r.close()

    def test_sales_outcomes_update_is_a_real_zip_download(self):
        r=self.client.get('/downloads/sales-outcomes-update.zip')
        self.assertEqual(r.status_code,200)
        self.assertEqual(r.data,Path('website-downloads/nairapips-admin-small.zip').read_bytes())
        self.assertIn('attachment',r.headers['Content-Disposition'])
        self.assertEqual(r.mimetype,'application/zip')
        self.assertIn('no-store',r.headers['Cache-Control'])
        r.close()

    def test_read_only_history_check_download_has_real_attachment(self):
        import io
        r=self.client.get('/downloads/rule-history-check.zip')
        self.assertEqual(r.status_code,200)
        self.assertEqual(r.mimetype,'application/zip')
        self.assertIn('attachment',r.headers['Content-Disposition'])
        self.assertIn('NairaPips-Rule-History-Check.zip',r.headers['Content-Disposition'])
        self.assertIn('no-store',r.headers['Cache-Control'])
        with zipfile.ZipFile(io.BytesIO(r.data)) as z:
            self.assertIsNone(z.testzip())
            self.assertEqual(set(z.namelist()),{'CHECK_ONLY.cmd','CHECK_RISK_HISTORY.py','README.txt'})
            script=z.read('CHECK_RISK_HISTORY.py').decode()
            self.assertNotIn('import MetaTrader5',script)
            self.assertNotIn('import requests',script)
            self.assertNotIn('subprocess',script)
        r.close()

    def setUp(self):
        self.app=Flask(__name__);register_panel_delivery(self.app)
        @self.app.get('/admin/private_fixture')
        def protected():return jsonify(error='Authentication required'),401
        self.client=self.app.test_client()
    def test_admin_aliases_serve_exact_tested_ui_without_cache(self):
        expected=Path('website-downloads/admin_clean_cpanel.html').read_bytes()
        for path in ['/control-panel','/admin/admin_clean.html']:
            r=self.client.get(path);self.assertEqual(r.status_code,200);self.assertEqual(r.data,expected)
            self.assertEqual(r.mimetype,'text/html');self.assertIn('no-store',r.headers['Cache-Control']);self.assertEqual(r.headers['X-NairaPips-Panel-Release'],RELEASE)
            self.assertNotIn('Set-Cookie',r.headers);r.close()
        self.assertEqual(self.client.get('/admin/private_fixture').status_code,401)
    def test_related_trader_preview_and_dashboard_links_resolve(self):
        for path in ['/dashboard/trader_clean.html']:
            r=self.client.get(path);self.assertEqual(r.status_code,200);self.assertEqual(r.data,Path('website-downloads/trader_clean.html').read_bytes());r.close()
    def test_entry_and_registration_have_separate_routes(self):
        for route,file in [('/dashboard/','trader_entry_redirect.html'),('/dashboard/index.html','trader_entry_redirect.html'),('/dashboard/register.html','trader_login.html')]:
            r=self.client.get(route)
            self.assertEqual(r.status_code,200)
            self.assertEqual(r.data,Path('website-downloads',file).read_bytes());r.close()
    def test_referral_portal_is_available_on_the_dashboard_host(self):
        r=self.client.get('/dashboard/referral.html')
        self.assertEqual(r.status_code,200)
        self.assertEqual(r.data,Path('website-downloads/referral.html').read_bytes())
        self.assertIn('no-store',r.headers['Cache-Control'])
        self.assertIn(b'/np2_referral/profile',r.data)
        self.assertIn(b"Authorization:'Bearer '+token",r.data)
        self.assertNotIn('Set-Cookie',r.headers)
        r.close()
    def test_referral_handoff_requires_valid_token_and_trusted_origin(self):
        app=Flask('referral-handoff')
        register_panel_delivery(app, verify_trader=lambda token,tid: token=='fixture-session' and tid=='owner')
        client=app.test_client()
        form={'trader_id':'owner','auth_token':'fixture-session'}
        for body,origin in [(form,'https://evil.invalid'),({'trader_id':'other','auth_token':'fixture-session'},'https://nairapips.com'),({'trader_id':'owner','auth_token':'expired'},'https://nairapips.com')]:
            r=client.post('/dashboard/referral.html',data=body,headers={'Origin':origin})
            self.assertEqual(r.status_code,401)
            self.assertNotIn(b'NP_REFERRAL_HANDOFF',r.data)
        r=client.post('/dashboard/referral.html',data=form,headers={'Origin':'https://nairapips.com'})
        self.assertEqual(r.status_code,200)
        self.assertIn(b'window.NP_REFERRAL_HANDOFF=',r.data)
        self.assertIn(b'"token":"fixture-session"',r.data)
        self.assertIn('no-store',r.headers['Cache-Control'])
        self.assertEqual(r.headers['Referrer-Policy'],'no-referrer')
        self.assertNotIn('Location',r.headers)
        self.assertNotIn('Set-Cookie',r.headers)

    def test_restore_archive_has_exact_filename_content_and_no_other_paths(self):
        with zipfile.ZipFile('website-downloads/admin-restore.zip') as z:
            self.assertEqual(z.namelist(),['admin/admin_clean.html'])
            self.assertEqual(z.read('admin/admin_clean.html'),Path('website-downloads/admin_clean_cpanel.html').read_bytes())
            self.assertEqual((z.getinfo('admin/admin_clean.html').external_attr>>16)&0o777,0o644)
    def test_path_traversal_is_not_a_file_server(self):
        self.assertEqual(self.client.get('/control-panel/../../app.py').status_code,404)
if __name__=='__main__':unittest.main()
