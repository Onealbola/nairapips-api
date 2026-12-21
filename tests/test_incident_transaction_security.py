import unittest
from flask import Flask, jsonify
from unittest.mock import Mock
from incident_transaction_security import install, HELD_IDS, held_email


class TransactionSecurityTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        from flask import request
        self.original = Mock(side_effect=lambda token: {'customer-token':'customer',
                        'held-token':next(iter(HELD_IDS))}.get(token, ''))
        self.runtime = {'_trader_id_from_auth_token':self.original,
                        '_request_trader_auth_token':lambda:request.headers.get('X-Test-Token', '')}
        def authenticate(requested=None):
            who = self.runtime['_trader_id_from_auth_token'](self.runtime['_request_trader_auth_token']())
            return (who, None) if who and (not requested or requested == who) else ('', 'Unauthorized')
        self.runtime['_authenticated_trader_id_for_request'] = authenticate
        self.started = Mock()
        def handler():
            self.started()
            return jsonify(success=True,owner=(request.get_json(silent=True) or {}).get('trader_id'))
        for index, path in enumerate(['/create_challenge_purchase','/create_payout',
                '/trader/package_checkout','/np2_referral/payout_request','/login_trader',
                '/register_trader','/payment_accounts','/monitoring_snapshot']):
            self.app.add_url_rule(path,'route'+str(index),handler,methods=['GET','POST','OPTIONS'])
        install(self.app,self.runtime)
        self.client=self.app.test_client()

    def test_missing_or_other_owner_token_cannot_start_transactions(self):
        for path in ['/create_challenge_purchase','/create_payout','/trader/package_checkout',
                     '/np2_referral/payout_request']:
            for headers, body in [({}, {'trader_id':'customer'}),
                                  ({'X-Test-Token':'customer-token'}, {'trader_id':'other'})]:
                self.assertEqual(self.client.post(path,headers=headers,json=body).status_code,401)
        self.started.assert_not_called()

    def test_legitimate_owner_and_legacy_identity_resolution(self):
        for body in [{'trader_id':'customer'}, {'email':'own@example.com'}]:
            r=self.client.post('/create_challenge_purchase',headers={'X-Test-Token':'customer-token'},json=body)
            self.assertEqual(r.status_code,200)
            self.assertEqual(r.json['owner'],'customer')

    def test_held_sessions_and_registration_aliases_are_denied(self):
        self.assertEqual(self.runtime['_trader_id_from_auth_token']('held-token'),'')
        self.assertEqual(self.client.get('/payment_accounts',headers={'X-Test-Token':'held-token'}).status_code,403)
        for email in ['plainpaul109@gmail.com','plain.paul109+new@gmail.com','8t7cv5lvki@euploading.com']:
            for path in ['/register_trader','/login_trader']:
                self.assertEqual(self.client.post(path,json={'email':email}).status_code,403)
        self.started.assert_not_called()

    def test_other_customers_public_catalogue_and_fleet_are_unaffected(self):
        self.assertFalse(held_email('other+plainpaul109@gmail.com'))
        self.assertFalse(held_email('other@euploading.com'))
        for path in ['/payment_accounts','/monitoring_snapshot']:
            self.assertEqual(self.client.get(path).status_code,200)
        self.assertEqual(self.client.post('/register_trader',json={'email':'real@example.com'}).status_code,200)
        self.assertEqual(self.client.options('/create_payout').status_code,200)
