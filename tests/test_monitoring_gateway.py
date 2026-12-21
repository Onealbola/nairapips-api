import json
import os
import unittest
from unittest.mock import Mock, patch
from flask import Flask
from monitoring_gateway import register_monitoring_gateway, PREFIX

ID = 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee'


class GatewayTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.http = Mock()
        self.upstream = Mock(status_code=200, content=b'[]', headers={'Content-Range': '0-0/1'})
        self.upstream.json.return_value = []
        self.http.request.return_value = self.upstream
        self.env = patch.dict(os.environ, {'NP_EQUITY_TRAILING_INGEST_KEY': 'collector-fixture'})
        self.env.start()
        self.addCleanup(self.env.stop)
        for path in ['/traders_raw', '/np_unified_mt5_sync', '/sync_trades']:
            self.app.add_url_rule(path, path, lambda: 'accepted', methods=['GET','POST'])
        register_monitoring_gateway(self.app, {'requests': self.http,
            'SUPABASE_SERVICE_ROLE_KEY': 'database-private-fixture',
            'SUPABASE_URL': 'https://database.invalid'})
        self.client = self.app.test_client()
        self.auth = {'Authorization': 'Bearer collector-fixture'}

    def test_legacy_feeds_and_mutations_are_not_public_or_forwarded_spoofable(self):
        for path in ['/traders_raw','/np_unified_mt5_sync','/sync_trades']:
            self.assertEqual(self.client.get(path).status_code,401)
            self.assertEqual(self.client.get(path,headers={'X-Forwarded-For':'163.5.178.142, 8.8.8.8'}).status_code,401)
            self.assertEqual(self.client.get(path,headers={'X-NP-Trailing-Key':'collector-fixture'}).status_code,200)
            self.assertEqual(self.client.get(path,headers={'X-Forwarded-For':'163.5.178.142'}).status_code,200)
            self.assertEqual(self.client.get(path,headers={'X-Forwarded-For':'163.5.178.142,172.71.150.145'}).status_code,200)
            self.assertEqual(self.client.get(path,headers={'X-Forwarded-For':'163.5.178.142,172.70.10.2,172.71.150.145'}).status_code,401)

    def test_no_public_database_proxy_or_commercial_mutations(self):
        for method, resource in [('GET', 'trader_accounts'), ('POST', 'rpc/np_monitoring_registry_read')]:
            response = self.client.open(PREFIX + resource, method=method, json={})
            self.assertEqual(response.status_code, 401)
        for method, resource in [('POST', 'challenge_purchases'), ('PATCH', 'payouts'),
                                 ('DELETE', 'trader_accounts'), ('POST', 'rpc/np_package_approve_purchase')]:
            response = self.client.open(PREFIX + resource, method=method, json={}, headers=self.auth)
            self.assertEqual(response.status_code, 403)
        self.http.request.assert_not_called()

    def test_registry_read_is_authenticated_private_bounded_and_not_retried(self):
        response = self.client.post(PREFIX + 'rpc/np_monitoring_registry_read', json={}, headers=self.auth)
        self.assertEqual(response.status_code, 200)
        call = self.http.request.call_args
        self.assertEqual(call.args[1], 'https://database.invalid/rest/v1/rpc/np_monitoring_registry_read')
        self.assertEqual(call.kwargs['headers']['Authorization'], 'Bearer database-private-fixture')
        self.assertEqual(call.kwargs['timeout'], (2, 5))
        self.assertFalse(call.kwargs['allow_redirects'])
        self.assertEqual(response.headers['Cache-Control'], 'no-store, private')
        self.assertNotIn('fixture', response.get_data(as_text=True))
        self.http.request.assert_called_once()

    def test_exact_snapshot_patch_and_cas_filters_preserved(self):
        response = self.client.patch(PREFIX + 'trader_accounts', query_string={'id': 'eq.' + ID},
            json={'current_equity': 500000, 'updated_at': 'fixture'}, headers=self.auth)
        self.assertEqual(response.status_code, 200)
        self.assertIn(('id', 'eq.' + ID), self.http.request.call_args.kwargs['params'])
        self.http.reset_mock()
        for query, body in [({}, {'current_equity': 1}), ({'id': 'eq.' + ID}, {'trader_id': ID})]:
            self.assertEqual(self.client.patch(PREFIX + 'trader_accounts', query_string=query,
                json=body, headers=self.auth).status_code, 403)
        self.http.request.assert_not_called()

    def test_private_settings_only_exact_monitoring_keys(self):
        for resource in ['package_studio_private_settings',
                         'package_studio_private_settings?key=eq.business_secrets']:
            self.assertEqual(self.client.get(PREFIX + resource, headers=self.auth).status_code, 403)
        response = self.client.patch(PREFIX + 'package_studio_private_settings',
            query_string={'key': 'eq.equity_drawdown_v1:' + ID, 'value': 'eq.previous'},
            json={'value': 'new'}, headers=self.auth)
        self.assertEqual(response.status_code, 200)
        self.assertIn(('value', 'eq.previous'), self.http.request.call_args.kwargs['params'])

    def test_trader_login_secrets_are_not_forwarded(self):
        self.upstream.json.return_value = [{'id': ID, 'password': 'private',
            'password_hash': 'private', 'golden_ticket': 'private', 'mt5_login': '486000000'}]
        response = self.client.get(PREFIX + 'traders', headers=self.auth)
        self.assertEqual(response.status_code, 200)
        self.assertNotIn('private', response.get_data(as_text=True))
        self.assertEqual(response.json[0]['mt5_login'], '486000000')

    def test_errors_cannot_echo_credentials_and_no_mutation_retry(self):
        self.upstream.status_code = 400
        self.upstream.json.return_value = {'message': 'failed row includes private-password'}
        response = self.client.post(PREFIX + 'monitoring_snapshots', json={'equity': 1}, headers=self.auth)
        self.assertEqual(response.status_code, 400)
        self.assertNotIn('private-password', response.get_data(as_text=True))
        self.http.request.assert_called_once()

    def test_missing_column_compatibility_is_preserved_without_failing_row(self):
        self.upstream.status_code = 400
        self.upstream.json.return_value = {'message': "Could not find the 'legacy_field' column", 'details': 'private-row'}
        response = self.client.post(PREFIX + 'monitoring_snapshots', json={}, headers=self.auth)
        self.assertIn('legacy_field', response.json['message'])
        self.assertNotIn('private-row', response.get_data(as_text=True))
