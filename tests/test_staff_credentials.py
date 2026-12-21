import unittest
from flask import Flask, jsonify
from staff_access import install
from staff_credentials import new_password_hash, password_matches


class PasswordTests(unittest.TestCase):
    def test_new_password_is_hashed_and_hash_cannot_be_used_as_password(self):
        raw = 'new-private-fixture-password'
        stored = new_password_hash(raw)
        self.assertNotEqual(stored, raw)
        self.assertTrue(password_matches(raw, stored))
        self.assertFalse(password_matches('wrong', stored))
        self.assertFalse(password_matches(stored, stored))
        self.assertTrue(password_matches('legacy-fixture', 'legacy-fixture'))

    def test_short_new_password_is_not_accepted(self):
        with self.assertRaises(ValueError):
            new_password_hash('short')

    def test_password_change_revokes_old_staff_session(self):
        app = Flask(__name__)
        token = {'id': '1', 'role': 'super_admin', 'issued_at': 100}
        row = {'id': 1, 'role': 'super_admin', 'status': 'active',
               'updated_at': '1970-01-01T00:03:20+00:00'}
        class Store:
            def read(self, id=None):
                return dict(row)
        install(app, {'_request_admin_auth': lambda: dict(token)}, Store())
        client = app.test_client()
        self.assertEqual(client.get('/admin/staff_session').status_code, 401)
        token['issued_at'] = 201
        self.assertEqual(client.get('/admin/staff_session').status_code, 200)
        row['status'] = 'disabled'
        self.assertEqual(client.get('/admin/staff_session').status_code, 401)
