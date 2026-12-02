"""Failure coalescing must reduce reads, never fabricate data or replay writes."""
import ast,unittest,threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

class FailureBackoffTests(unittest.TestCase):
 def setUp(self):
  tree=ast.parse(Path('app.py').read_text());names={'_NP_READ_CACHE','_NP_READ_CACHE_LOCKS','_NP_READ_FAILURES','_NP_READ_FAILURE_COOLDOWN'}
  nodes=[n for n in tree.body if (isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id in names for t in n.targets)) or (isinstance(n,ast.FunctionDef) and n.name in {'_np_cache_lock_for','np_cached_read','np_invalidate'}) or (isinstance(n,ast.ClassDef) and n.name=='CachedReadUnavailable')]
  self.now=100.;self.env={'time':SimpleNamespace(time=lambda:self.now,monotonic=lambda:self.now)};exec(compile(ast.Module(body=nodes,type_ignores=[]),'read-cache','exec'),self.env)
 def test_concurrent_failed_read_runs_once_then_recovers(self):
  fetch=Mock(side_effect=TimeoutError('private detail'));errors=[]
  def read():
   try:self.env['np_cached_read']('admin_bootstrap',30,fetch)
   except Exception as e:errors.append(e)
  with ThreadPoolExecutor(max_workers=6) as pool:list(pool.map(lambda _:read(),range(6)))
  self.assertEqual(fetch.call_count,1);self.assertEqual(len(errors),6)
  self.assertFalse(self.env['_NP_READ_CACHE']);self.assertTrue(any(isinstance(e,self.env['CachedReadUnavailable']) for e in errors))
  self.now+=16;fetch.side_effect=None;fetch.return_value={'complete':True}
  self.assertEqual(self.env['np_cached_read']('admin_bootstrap',30,fetch),{'complete':True});self.assertEqual(fetch.call_count,2)
 def test_confirmed_write_invalidation_allows_new_read(self):
  bad=Mock(side_effect=TimeoutError())
  with self.assertRaises(TimeoutError):self.env['np_cached_read']('public_plans_snapshot',5,bad)
  self.env['np_invalidate']('public_plans_snapshot');good=Mock(return_value=['verified'])
  self.assertEqual(self.env['np_cached_read']('public_plans_snapshot',5,good),['verified'])
 def test_cooldown_does_not_replace_missing_data_with_zero_or_serve_expired_data(self):
  self.env['_NP_READ_CACHE']['admin_bootstrap']=({'count':123},99.)
  with self.assertRaises(TimeoutError):self.env['np_cached_read']('admin_bootstrap',30,Mock(side_effect=TimeoutError()))
  with self.assertRaises(self.env['CachedReadUnavailable']):self.env['np_cached_read']('admin_bootstrap',30,Mock(return_value={'count':0}))
if __name__=='__main__':unittest.main()
