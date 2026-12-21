import unittest
from unittest.mock import Mock
import httpx
import requests
from urllib.parse import urlsplit, parse_qs
from business_visibility import read_arguments, EXCLUSION, BusinessHttp
from database_transport import create_database_client

ROOT = 'https://database.invalid'


class VisibilityTests(unittest.TestCase):
    def test_scope_and_writes_are_preserved(self):
        for method, url in [('POST', ROOT+'/rest/v1/trader_accounts'),
                            ('PATCH', ROOT+'/rest/v1/mt5_pool'),
                            ('GET', ROOT+'/rest/v1/np_live_account_state'),
                            ('GET', 'https://other.invalid/rest/v1/trader_accounts')]:
            params = {'id': 'eq.original'}
            self.assertEqual(read_arguments(ROOT, method, url, params), (url, params))

    def test_filter_runs_before_limit_and_keeps_existing_boolean_conditions(self):
        url, params = read_arguments(ROOT, 'GET', ROOT+'/rest/v1/trader_accounts?trader_id=eq.original',
            {'limit': 1000, 'or': '(stage.eq.phase1,stage.eq.phase2)', 'and': '(monitoring_enabled.eq.true)'})
        data = dict(params)
        self.assertEqual(url, ROOT+'/rest/v1/trader_accounts')
        self.assertEqual(data['trader_id'], 'eq.original')
        self.assertEqual(data['or'], '(stage.eq.phase1,stage.eq.phase2)')
        self.assertEqual(data['limit'], 1000)
        self.assertEqual(data['and'], '(and(monitoring_enabled.eq.true),'+EXCLUSION+')')

    def test_sdk_applies_filter_without_losing_credentials_or_identity(self):
        seen=[]
        def handler(request):
            seen.append(request)
            return httpx.Response(200,json=[])
        db=create_database_client(ROOT, 'private-fixture', transport=httpx.MockTransport(handler))
        try:
            db.table('trader_accounts').select('id').eq('trader_id','original').limit(1000).execute()
            query=seen[0].url.params
            self.assertEqual(query['trader_id'],'eq.original')
            self.assertEqual(query['and'],'('+EXCLUSION+')')
            self.assertEqual(seen[0].headers['Authorization'],'Bearer private-fixture')
        finally:
            db.postgrest.session.close()

    def test_rest_facade_preserves_timeouts_range_and_mutation_payload(self):
        module=Mock();http=BusinessHttp(module,ROOT)
        http.get(ROOT+'/rest/v1/mt5_pool',params=[('status','eq.available')],timeout=(2,4),headers={'Range':'0-99'})
        call=module.request.call_args
        self.assertEqual(call.args,('GET',ROOT+'/rest/v1/mt5_pool'))
        self.assertEqual(call.kwargs['timeout'],(2,4))
        self.assertIn(('status','eq.available'),call.kwargs['params'])
        self.assertEqual(call.kwargs['headers'],{'Range':'0-99'})
        http.request('PATCH',ROOT+'/rest/v1/mt5_pool',params={'id':'eq.original'},json={'status':'assigned'})
        self.assertEqual(module.request.call_args.kwargs['params'],{'id':'eq.original'})

    def test_session_reader_applies_same_scope_without_network(self):
        session=BusinessHttp(requests,ROOT).Session()
        response=requests.Response();response.status_code=200;response._content=b'[]'
        session.send=Mock(return_value=response)
        try:
            session.get(ROOT+'/rest/v1/traders',params={'id':'eq.original'},timeout=(2,4))
            request=session.send.call_args.args[0]
            query=parse_qs(urlsplit(request.url).query)
            self.assertEqual(query['id'],['eq.original'])
            self.assertEqual(query['and'],['('+EXCLUSION+')'])
        finally:
            session.close()
