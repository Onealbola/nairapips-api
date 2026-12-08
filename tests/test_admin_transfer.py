import gzip,unittest
from flask import Flask,jsonify
from admin_transfer import install,ALIASES
class TransferTests(unittest.TestCase):
 def setUp(self):
  self.app=Flask(__name__);self.rows=[{'id':str(i),'name':'Example trader','record':'retained '*100} for i in range(100)]
  self.payload={'success':True,'traders':self.rows,'accounts':[{'id':'account'}],'purchases':[{'id':'purchase','amount':7200,'payment_proof_url':'unchanged'}],'counts':{'traders':100}}
  for alias,canonical in ALIASES.items():
   if canonical in self.payload:self.payload[alias]=self.payload[canonical]
  @self.app.get('/admin_bootstrap')
  def bootstrap():return jsonify(self.payload)
  @self.app.get('/admin/finance_source')
  def finance():return jsonify(self.payload)
  @self.app.get('/other')
  def other():return jsonify(self.payload)
  install(self.app);self.client=self.app.test_client()
 def test_compact_retains_every_canonical_record_amount_and_proof(self):
  result=self.client.get('/admin_bootstrap?compact=1');data=result.json
  self.assertEqual(data['traders'],self.rows);self.assertEqual(data['purchases'],self.payload['purchases']);self.assertEqual(data['counts'],self.payload['counts']);self.assertNotIn('all_traders',data)
  self.assertLess(len(result.data),len(self.client.get('/admin_bootstrap').data)/3)
 def test_legacy_clients_keep_aliases_and_compress_exact_json(self):
  original=self.client.get('/admin_bootstrap').data
  r=self.client.get('/admin_bootstrap',headers={'Accept-Encoding':'gzip'})
  self.assertEqual(gzip.decompress(r.data),original);self.assertIn('all_traders',self.client.get('/admin_bootstrap').json);self.assertLess(len(r.data),len(original)/10)
 def test_distinct_alias_data_is_never_discarded(self):
  self.payload['data']=[{'id':'unique'}];self.assertEqual(self.client.get('/admin_bootstrap?compact=1').json['data'],[{'id':'unique'}])
 def test_no_compression_when_refused_and_other_routes_unchanged(self):
  for value in ['gzip;q=0','identity','']:
   self.assertNotIn('Content-Encoding',self.client.get('/admin_bootstrap',headers={'Accept-Encoding':value}).headers)
  self.assertIn('all_traders',self.client.get('/other?compact=1').json)

 def test_financial_ledger_compresses_without_dropping_fields(self):
  r=self.client.get('/admin/finance_source?compact=1',headers={'Accept-Encoding':'gzip'})
  import json
  self.assertEqual(json.loads(gzip.decompress(r.data)),self.payload)
