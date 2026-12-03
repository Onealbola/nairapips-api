from datetime import datetime
from zoneinfo import ZoneInfo
import unittest
from sales_outcomes import build_report

NOW=datetime(2026,12,3,8,tzinfo=ZoneInfo('Africa/Lagos'))
class CashFlowTests(unittest.TestCase):
 def fixture(self):
  purchases=[dict(id='p'+str(i),trader_id='t'+str(i),created_at=day,status='approved',plan_name='LEGEND',fee=40000) for i,day in enumerate(['2026-12-01','2026-11-30','2026-11-29','2026-12-02'])]
  accounts=[dict(id='a'+str(i),trader_id='t'+str(i),purchase_id='p'+str(i),stage='funded',mt5_login=str(i),account_status='archived') for i in range(4)]
  payouts=[dict(id='pay'+str(i),trader_id='t'+str(i),trader_account_id='a'+str(i),status='paid',amount=value,paid_at='2026-12-03T06:43:00Z') for i,value in enumerate([24500,45000,45000,21340])]
  payouts.append(dict(id='earlier',trader_id='t0',trader_account_id='a0',status='paid',amount=25300,paid_at='2026-12-02T06:00:00Z'))
  return purchases,accounts,payouts
 def report(self,purchases,accounts,payouts):return build_report(purchases,accounts,'2026-12-01','2026-12-02',payouts,now=NOW)
 def test_today_cash_and_selected_purchase_history_are_distinct_and_reconcile(self):
  p,a,pay=self.fixture();r=self.report(p,a,pay)
  self.assertEqual(r['summary']['sold'],2);self.assertEqual(r['summary']['payout_amount'],71140)
  self.assertEqual(r['cash_flow']['today']['payout_amount'],135840);self.assertEqual(r['cash_flow']['today']['paid_payout_count'],4)
  self.assertEqual(r['cash_flow']['period']['payout_amount'],25300)
  self.assertEqual(sum(x['amount'] for x in r['cash_flow']['today']['records']),135840)
 def test_duplicates_pending_and_excluded_payments_do_not_inflate(self):
  p,a,pay=self.fixture();pay += [dict(pay[0]),dict(pay[0],id='pending',status='pending'),dict(pay[0],id='test',mark_as_test=True),dict(pay[0],id='excluded',excluded_from_revenue=True)]
  self.assertEqual(self.report(p,a,pay)['cash_flow']['today']['payout_amount'],135840)
 def test_actual_disbursement_zero_and_legacy_amount_fallback(self):
  p,a,pay=self.fixture();pay[0]['payout_amount']=999999;pay[0]['amount']=0;pay[1]['amount']=None;pay[1]['payout_amount']=45000
  self.assertEqual(self.report(p,a,pay)['cash_flow']['today']['payout_amount'],111340)
 def test_nigerian_midnight_and_missing_dates(self):
  p,a,pay=self.fixture();pay[0]['paid_at']='2026-12-02T23:30:00Z';pay[1]['paid_at']=None
  r=self.report(p,a,pay)['cash_flow'];self.assertEqual(r['today']['payout_amount'],90840);self.assertEqual(r['undated_paid_records'],1)
 def test_wrong_owner_never_inflates_purchase_milestones(self):
  p,a,pay=self.fixture();a.append(dict(a[0],id='wrong-owner',trader_id='someone-else',account_status='breached',stage='phase1'))
  r=self.report(p,a,pay);self.assertFalse(r['rows'][-1]['phase1_breached']);self.assertEqual(r['summary']['breached'],0)
 def test_test_sales_are_not_real_purchase_cards(self):
  p,a,pay=self.fixture();p[0]['mark_as_test']=True
  r=self.report(p,a,pay);self.assertEqual(r['summary']['sold'],1);self.assertEqual(r['cash_flow']['today']['payout_amount'],135840)
 def test_invalid_cash_is_not_reported_as_zero(self):
  for value in [None,'NaN',-1,'bad']:
   with self.subTest(value=value):
    p,a,pay=self.fixture();pay[0]['amount']=value
    with self.assertRaises(ValueError):self.report(p,a,pay)
if __name__=='__main__':unittest.main()
