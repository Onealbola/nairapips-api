"""Incident containment boundaries, with no production requests or issued tokens."""
import ast
import copy
import os
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from flask import Flask, jsonify

ROOT = Path(__file__).resolve().parents[1]
TREE = ast.parse((ROOT / 'app.py').read_bytes())


class IncidentBoundaries(unittest.TestCase):
    def test_server_database_configuration_never_uses_public_key(self):
        source = (ROOT / 'app.py').read_text()
        start = source.index('SUPABASE_URL = os.getenv(')
        end = source.index('from database_transport import', start)
        config = source[start:end]
        with patch.dict(os.environ, {'SUPABASE_URL': 'https://fixture.invalid',
                                      'SUPABASE_KEY': 'public-fixture',
                                      'SUPABASE_SERVICE_ROLE_KEY': 'private-fixture'}, clear=True):
            ns = {'os': os}
            exec(config, ns)
            self.assertEqual(ns['SUPABASE_KEY'], 'private-fixture')
            self.assertEqual(ns['SUPABASE_PUBLIC_KEY'], 'public-fixture')
        with patch.dict(os.environ, {'SUPABASE_URL': 'https://fixture.invalid',
                                      'SUPABASE_KEY': 'public-fixture'}, clear=True):
            with self.assertRaises(RuntimeError):
                exec(config, {'os': os})

    def test_session_configuration_uses_only_private_material(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == '_trader_auth_secret')
        ns = {'os': os, 'SUPABASE_SERVICE_ROLE_KEY': 'private-fixture',
              'SUPABASE_KEY': 'public-fixture'}
        exec(compile(ast.Module(body=[node], type_ignores=[]), 'fixture', 'exec'), ns)
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(ns['_trader_auth_secret'](), b'private-fixture')
        with patch.dict(os.environ, {'TRADER_AUTH_SECRET': 'dedicated-private-fixture'}, clear=True):
            self.assertEqual(ns['_trader_auth_secret'](), b'dedicated-private-fixture')

    def test_receiving_account_write_stops_before_database_without_admin(self):
        node = copy.deepcopy(next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                                 and n.name == 'save_payment_accounts'))
        node.decorator_list = []
        app = Flask(__name__)
        db = Mock(side_effect=AssertionError('Database must not be reached'))
        ns = {'_require_admin': lambda: (None, (jsonify(error='Sign in'), 401)),
              'supabase': db}
        exec(compile(ast.Module(body=[node], type_ignores=[]), 'fixture', 'exec'), ns)
        with app.test_request_context('/', method='POST'):
            response = app.make_response(ns['save_payment_accounts']())
        self.assertEqual(response.status_code, 401)
        db.assert_not_called()

    def test_builtin_admin_shortcut_has_no_default_password(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == 'staff_login')
        calls = [n for n in ast.walk(node) if isinstance(n, ast.Call)
                 and isinstance(n.func, ast.Attribute) and n.func.attr == 'getenv'
                 and n.args and isinstance(n.args[0], ast.Constant)
                 and str(n.args[0].value).startswith('NAIRAPIPS_BOOTSTRAP_ADMIN_')]
        self.assertEqual(len(calls), 2)
        for call in calls:
            self.assertEqual(ast.literal_eval(call.args[1]), '')
