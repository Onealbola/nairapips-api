import copy,json,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone,timedelta
from decimal import Decimal
from unittest.mock import patch
import reviewed_journal_recovery as r
from equity_drawdown import spec,fingerprint,evaluate,initial
from plan_risk_controls import freeze
NOW=datetime(2026,12,11,6,35,14,tzinfo=timezone.utc)
def row():
 result=dict(id=r.ACCOUNT,trader_id='a8d1bae2-a622-4f37-8ad9-5da706f7c5ba',purchase_id='01823c01-d84b-4d98-b0bf-cb45ebd1c54a',mt5_login=r.LOGIN,mt5_server='Exness-MT5Trial10',stage='phase1',start_balance=2500000,dd_limit_percent=5,monitoring_enabled=True,account_status='assigned_active',created_at='2026-12-10T19:04:45+00:00',journey_source=freeze('equity_trailing_v1:purchase_rule_continuity_v1',dict(daily_drawdown='0',payout_frequency='Daily',resets={'phase1':'6000'},trailing_formula='highest_closed_balance_percent')))
 result['drawdown_rules']=spec(result)
 return result
def report():
 return dict(login=r.LOGIN,server='Exness-MT5Trial10',observed_at=NOW.isoformat(),capital=2500000,balance=2467149.65,equity=2488609.14,floating_profit=21459.49,credit=0,funding_net='2500000',full_balance_ledger='2467149.65',replayed_balance='2467149.65',highest_closed_balance='2500000',closed_balance_floor='2375000',drawdown_limit_percent='5',audit_complete=True,full_ledger_reconciles=True,closed_history_replay_available=True,missing_floating_history_requires_review=True,historical_floating_equity_available=False,closed_history_floor_breached=False,first_closed_history_breach=None)
class Tests(unittest.TestCase):
 def test_real_roster_projection_uses_complete_worker_record(self):
  projected=row();projected.pop('purchase_id');projected.pop('start_balance');projected['account_size']=2500000
  state=r.proposal(projected,report(),NOW)
  self.assertEqual(state['rules_hash'],r.RULES_HASH)
  for change in ({'purchase_id':'00000000-0000-4000-8000-000000000001'},{'account_size':1500000},{'dd_limit_percent':6}):
   with self.assertRaises(ValueError):r.proposal(dict(projected,**change),report(),NOW)
  projected['drawdown_rules']=dict(projected['drawdown_rules'],limit='6')
  with self.assertRaises(ValueError):r.proposal(projected,report(),NOW)
 def test_reviewed_rules_preserved_and_floating_gap_not_cleared(self):
  state=r.proposal(row(),report(),NOW)
  self.assertEqual(state['rules_hash'],fingerprint(spec(row())));self.assertEqual(state['highest_balance'],'2500000')
  self.assertEqual(Decimal(state['drawdown_floor']),Decimal('2375000'));self.assertFalse(state['breached'])
  self.assertTrue(state['reviewed_recovery']['missing_floating_history_requires_review']);self.assertFalse(state['reviewed_recovery']['past_floating_breach_clearance'])
  after=evaluate(spec(row()),state,2375000,(NOW+timedelta(seconds=1)).isoformat(),balance=2375000,peak_balance=2500000)
  self.assertTrue(after['breached']);self.assertTrue(after['reviewed_recovery']['missing_floating_history_requires_review'])
 def test_wrong_identity_changed_rules_terminal_or_package_blocked(self):
  for change in ({'id':'00000000-0000-4000-8000-000000000001'},{'mt5_login':'42'},{'dd_limit_percent':6},{'account_status':'breached_archived'},{'monitoring_enabled':False},{'package_contract_id':'contract'},{'breached_at':NOW.isoformat()}):
   with self.assertRaises(ValueError):r.proposal(dict(row(),**change),report(),NOW)
 def test_stale_or_unreconciled_or_crossed_reports_blocked(self):
  for change in ({'observed_at':(NOW-timedelta(seconds=26)).isoformat()},{'observed_at':(NOW+timedelta(seconds=1)).isoformat()},{'login':'42'},{'server':'other'},{'closed_history_floor_breached':True},{'first_closed_history_breach':{'ticket':1}},{'balance':2467148},{'funding_net':'2400000'},{'highest_closed_balance':'2499999'},{'closed_balance_floor':'2300000'},{'equity':2375000,'balance':2375000,'full_balance_ledger':'2375000','replayed_balance':'2375000','floating_profit':0},{'full_ledger_reconciles':False}):
   with self.assertRaises(ValueError):r.proposal(row(),dict(report(),**change),NOW)
 def test_new_proven_high_cannot_lower_floor(self):
  state=r.proposal(row(),dict(report(),highest_closed_balance='2600000',closed_balance_floor='2470000'),NOW)
  self.assertEqual(Decimal(state['drawdown_floor']),Decimal('2470000'))
 def test_install_is_insert_only_and_latches_block(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);worker=root/'worker.py';worker.write_text('');snapshot=root/'snapshot.json';snapshot.write_text(json.dumps({'accounts':[row()]}));audit=root/'audit.json';audit.write_text(json.dumps(report()));latches=root/'state';latches.mkdir()
   journal=root/'equity_dd_state'/(r.ACCOUNT+'.json')
   latch=latches/'breach_latch_shard_1.json';latch.write_text(json.dumps({r.LOGIN:{'breached':True}}))
   with self.assertRaises(ValueError):r.install_missing(worker,snapshot,audit,latches,NOW)
   self.assertFalse(journal.exists());latch.unlink()
   with patch.dict('os.environ',{'NP_EQUITY_DD_JOURNAL_DIR':str(journal.parent)}):
    result=r.install_missing(worker,snapshot,audit,latches,NOW);self.assertEqual(result['login'],r.LOGIN);raw=journal.read_bytes()
    with self.assertRaises(ValueError):r.install_missing(worker,snapshot,audit,latches,NOW)
    self.assertEqual(journal.read_bytes(),raw)
 def test_generated_recovery_script_has_exact_source_and_guard(self):
  source=Path('website-downloads/nairapips-dd-reviewed-recovery.ps1').read_text()
  self.assertIn(Path('reviewed_journal_recovery.py').read_text(),source);self.assertIn('-not $Apply',source)
  self.assertNotIn('Stop-ScheduledTask',source);self.assertNotIn('Set-ScheduledTask',source)
