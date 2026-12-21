import copy,json,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone,timedelta
from decimal import Decimal
import reviewed_journal_486509777 as recovery
from equity_drawdown import spec,fingerprint,evaluate
from plan_risk_controls import freeze

NOW=datetime(2026,12,21,14,7,52,tzinfo=timezone.utc)

def row():
    result=dict(id=recovery.ACCOUNT,trader_account_id=recovery.ACCOUNT,
        trader_id='76aaa7c6-2c0f-4943-bdc8-cba97c259f45',
        purchase_id='66f07d5c-5049-4d9b-8e52-7ba4d5a26c9f',mt5_login=recovery.LOGIN,
        mt5_server='Exness-MT5Trial10',stage='phase1',start_balance=2500000,
        dd_limit_percent=10,monitoring_enabled=True,account_status='assigned_active',
        created_at='2026-12-20T18:39:12+00:00',
        journey_source=freeze('equity_trailing_v1:purchase_rule_continuity_v1',dict(
            daily_drawdown='0',payout_frequency='Daily',resets={'phase1':'11000'},
            trailing_formula='highest_closed_balance_percent')))
    result['drawdown_rules']=spec(result)
    return result

def report():
    return dict(login=recovery.LOGIN,server='Exness-MT5Trial10',observed_at=NOW.isoformat(),
        capital=2500000,balance=2752550.22,equity=2752550.22,floating_profit=0,credit=0,
        funding_net='2500000',full_balance_ledger='2752550.22',replayed_balance='2752550.22',
        highest_closed_balance='2752550.22',closed_balance_floor='2477295.198',
        drawdown_limit_percent='10',audit_complete=True,full_ledger_reconciles=True,
        closed_history_replay_available=True,missing_floating_history_requires_review=True,
        historical_floating_equity_available=False,closed_history_floor_breached=False,
        first_closed_history_breach=None)

class ReviewedRecoveryTests(unittest.TestCase):
    def test_exact_purchased_rules_peak_and_history_gap_are_preserved(self):
        self.assertEqual(fingerprint(spec(row())),recovery.RULES_HASH)
        state=recovery.proposal(row(),report(),NOW)
        self.assertEqual(Decimal(state['highest_balance']),Decimal('2752550.22'))
        self.assertEqual(Decimal(state['drawdown_floor']),Decimal('2477295.198'))
        self.assertFalse(state['breached'])
        self.assertFalse(state['reviewed_recovery']['past_floating_breach_clearance'])
        self.assertTrue(state['reviewed_recovery']['missing_floating_history_requires_review'])
        later=evaluate(spec(row()),state,'2477295.198',(NOW+timedelta(seconds=1)).isoformat(),balance='2477295.198',peak_balance='2752550.22')
        self.assertTrue(later['breached'])

    def test_changed_owner_rules_or_purchase_never_recover(self):
        for change in [{'trader_id':'00000000-0000-4000-8000-000000000001'},
                {'purchase_id':'different'},{'dd_limit_percent':5},{'mt5_login':'486434007'},
                {'monitoring_enabled':False},{'account_status':'breached_archived'}]:
            with self.subTest(change=change),self.assertRaises(ValueError):
                recovery.proposal(dict(row(),**change),report(),NOW)

    def test_unreconciled_stale_crossed_or_guessed_history_never_recover(self):
        for change in [{'full_ledger_reconciles':False},{'audit_complete':False},
                {'closed_history_floor_breached':True},{'first_closed_history_breach':{'ticket':1}},
                {'observed_at':(NOW-timedelta(seconds=26)).isoformat()},
                {'drawdown_limit_percent':5},{'balance':2500000},{'funding_net':2400000},
                {'closed_balance_floor':2250000},{'historical_floating_equity_available':True}]:
            with self.subTest(change=change),self.assertRaises(ValueError):
                recovery.proposal(row(),dict(report(),**change),NOW)

    def test_existing_journal_and_any_latch_are_protected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);worker=root/'worker.py';worker.write_text('')
            snapshot=root/'snapshot.json';snapshot.write_text(json.dumps({'accounts':[row()]}))
            audit=root/'audit.json';audit.write_text(json.dumps(report()))
            latches=root/'state';latches.mkdir()
            latch=latches/'breach_latch_shard_03.json';latch.write_text(json.dumps({recovery.LOGIN:{'breached':True}}))
            with self.assertRaises(ValueError):recovery.install_missing(worker,snapshot,audit,latches,NOW)
            latch.unlink()
            result=recovery.install_missing(worker,snapshot,audit,latches,NOW)
            journal=Path(result['journal']);before=journal.read_bytes()
            with self.assertRaises(ValueError):recovery.install_missing(worker,snapshot,audit,latches,NOW)
            self.assertEqual(journal.read_bytes(),before)

    def test_delivered_script_uses_only_this_reviewed_case(self):
        source=Path('website-downloads/nairapips-dd-reviewed-recovery-486509777.ps1').read_text()
        self.assertIn("$Login -ne '486509777'",source)
        self.assertIn('$Shard=3,[switch]$Apply',source)
        self.assertIn(recovery.RULES_HASH,source)
        self.assertNotIn('order_send(',source)
