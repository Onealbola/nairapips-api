import ast,contextlib,importlib.util,io,json,pathlib,tempfile,unittest
from types import SimpleNamespace as N
from unittest.mock import Mock,patch
from decimal import Decimal
ROOT=pathlib.Path(__file__).resolve().parents[1]
source=ROOT/'dd-daily-history-release/audit_isolated.py'
spec=importlib.util.spec_from_file_location('isolated_audit',source);audit=importlib.util.module_from_spec(spec);spec.loader.exec_module(audit)

class AuditTests(unittest.TestCase):
 def test_closed_history_replay_preserves_prior_peak_and_breach(self):
  deals=[N(ticket=1,type=2,profit=2500000,time_msc=1000),N(ticket=2,type=0,profit=100000,commission=-1000,time_msc=2000),N(ticket=3,type=1,profit=-150000,time_msc=3000)]
  r=audit.replay_closed_history(list(reversed(deals)),2500000,5)
  self.assertEqual(Decimal(r['highest_closed_balance']),Decimal('2599000'));self.assertEqual(Decimal(r['closed_balance_floor']),Decimal('2469050'))
  self.assertTrue(r['closed_history_floor_breached']);self.assertEqual(r['first_closed_history_breach']['ticket'],3);self.assertTrue(r['missing_floating_history_requires_review'])
  # Later recovery must not erase an earlier crossing.
  deals.append(N(ticket=4,type=0,profit=300000,time_msc=4000))
  self.assertTrue(audit.replay_closed_history(deals,2500000,5)['closed_history_floor_breached'])
 def test_closed_replay_rejects_ambiguous_funding_or_missing_history(self):
  funding=N(ticket=1,type=2,profit=2500000,time_msc=1000)
  for deals in (None,[],[funding,funding],[N(ticket=1,type=2,profit=0,time_msc=1000)],[funding,N(ticket=2,type=2,profit=-100,time_msc=2000)],[funding,N(ticket=2,type=0,profit=100)]):
   with self.assertRaises((ValueError,TypeError)):audit.replay_closed_history(deals,2500000,5)
 def test_closed_replay_exact_boundary_and_no_floating_clearance(self):
  r=audit.replay_closed_history([N(ticket=1,type=2,profit=100,time_msc=1000),N(ticket=2,type=1,profit=-5,time_msc=2000)],100,5)
  self.assertTrue(r['closed_history_floor_breached']);self.assertTrue(r['missing_floating_history_requires_review'])
 def test_ledger_reconciles_without_claiming_historical_floating_equity(self):
  deals=[N(ticket=1,type=2,profit=5000000),N(ticket=2,type=0,profit=166223.58)]
  report=audit.ledger_summary(deals,5166223.58)
  self.assertTrue(report['full_ledger_reconciles']);self.assertFalse(report['historical_floating_equity_available']);self.assertEqual(report['executed_trading_deals'],1)
  self.assertFalse(audit.ledger_summary(deals,6000000)['full_ledger_reconciles'])
  with self.assertRaises(ValueError):audit.ledger_summary(None,0)
  with self.assertRaises(ValueError):audit.ledger_summary(deals+[deals[0]],0)
 def test_financial_identity_and_real_zero_loss(self):
  row=dict(mt5_login='42',mt5_server='Broker')
  self.assertTrue(audit.exact(N(login=42,server='broker',balance=100,equity=0,profit=-100,credit=0),row))
  self.assertFalse(audit.exact(N(login=42,server='broker',balance=100,equity=0,profit=0,credit=0),row))
  self.assertFalse(audit.exact(N(login=43,server='broker',balance=100,equity=100,profit=0,credit=0),row))
 def test_only_read_apis_and_exact_diagnostic_cleanup_are_present(self):
  tree=ast.parse(source.read_text())
  calls={n.func.attr for n in ast.walk(tree) if isinstance(n,ast.Call) and isinstance(n.func,ast.Attribute) and isinstance(n.func.value,ast.Name) and n.func.value.id=='mt5'}
  self.assertEqual(calls,{'initialize','shutdown','terminal_info','account_info','history_deals_get','positions_get','orders_get','last_error'})
  script=(ROOT/'website-downloads/nairapips-dd-isolated-audit.ps1').read_text()
  self.assertIn(source.read_text(),script)
  self.assertIn('$same.ExecutablePath -eq $auditExe',script)
  self.assertIn('$same.CreationDate -eq $_.CreationDate',script)
  self.assertNotIn('Stop-ScheduledTask',script)
  self.assertNotIn('Set-ScheduledTask',script)
 def test_separate_portable_terminal_no_secret_reporting_or_production_file_edits(self):
  with tempfile.TemporaryDirectory() as temp:
   root=pathlib.Path(temp);prod=root/'production';prod.mkdir();(prod/'terminal64.exe').write_bytes(b'exe');(prod/'support.dll').write_bytes(b'dll');(prod/'config').mkdir();(prod/'config'/'servers.dat').write_bytes(b'servers');(prod/'config'/'accounts.dat').write_bytes(b'secret-store')
   isolated=root/'audit';isolated.mkdir();out=root/'report.json';roster=root/'roster.json'
   roster.write_text(json.dumps({'accounts':[dict(mt5_login='42',mt5_server='Broker',mt5_investor_password='SECRET-SENTINEL',start_balance=5000000,dd_limit_percent=5)]}))
   before=(prod/'terminal64.exe').read_bytes()
   m=Mock();m.initialize.return_value=True;m.terminal_info.return_value=N(data_path=str(prod));m.account_info.return_value=N(login=42,server='Broker',balance=5166223.58,equity=5166223.58,profit=0,credit=0);m.positions_get.return_value=();m.orders_get.return_value=();m.history_deals_get.return_value=[N(ticket=1,type=2,profit=5000000,time_msc=1000),N(ticket=2,type=0,profit=166223.58,time_msc=2000)]
   console=io.StringIO()
   with patch.dict('sys.modules',{'MetaTrader5':m}),patch.object(audit.sys,'argv',['audit',str(root/'worker.py'),str(prod/'terminal64.exe'),str(isolated),str(roster),'42',str(out)]),patch('plan_risk_controls.broker_daily_realised',return_value=Decimal('166223.58')),patch('plan_risk_controls.frozen_terms',return_value={'trailing_formula':'highest_closed_balance_percent','daily_drawdown':'0'}),contextlib.redirect_stdout(console):audit.main()
   self.assertEqual(m.initialize.call_count,2)
   self.assertEqual(m.initialize.call_args.kwargs['path'],str(isolated/'terminal64.exe'));self.assertTrue(m.initialize.call_args.kwargs['portable'])
   self.assertNotIn('SECRET-SENTINEL',console.getvalue());self.assertNotIn('SECRET-SENTINEL',out.read_text())
   self.assertFalse((isolated/'config'/'accounts.dat').exists());self.assertFalse((isolated/'MQL5').exists())
   self.assertEqual((prod/'terminal64.exe').read_bytes(),before)
   self.assertTrue(json.loads(out.read_text())['full_ledger_reconciles'])
   self.assertTrue(json.loads(out.read_text())['closed_history_replay_available'])
   self.assertEqual(Decimal(json.loads(out.read_text())['highest_closed_balance']),Decimal('5166223.58'))
 def test_download_delivers_reviewed_script(self):
  from flask import Flask
  from panel_delivery import register_panel_delivery
  app=Flask(__name__);register_panel_delivery(app)
  response=app.test_client().get('/downloads/dd-isolated-audit.ps1')
  self.assertEqual(response.status_code,200);self.assertEqual(response.data,(ROOT/'website-downloads/nairapips-dd-isolated-audit.ps1').read_bytes());response.close()
