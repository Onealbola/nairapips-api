import unittest
from sales_outcomes import build_report

class ResetRevenueTests(unittest.TestCase):
    def test_resets_add_revenue_without_inflating_purchase_outcomes(self):
        def row(id, fee, **kw):
            return dict(id=id,trader_id='owner',trader_name='Trader',created_at='2026-12-29T05:00:00Z',payment_status='approved',status='completed',final_fee=fee,**kw)
        purchases=[row('new1',11500),row('new2',11500),row('reset1',6000,admin_note='[NP_RESET_REQUEST:phase1]'),row('reset2',6000,purchase_type='phase1_reset')]
        purchases += [dict(purchases[2]),row('test',99999,mark_as_test=True),row('excluded',99999,excluded_from_revenue=True),dict(row('pending',99999),payment_status='pending',status='pending'),dict(row('old',99999),created_at='2026-11-01T00:00:00Z')]
        report=build_report(purchases,[],'2026-12-01','2026-12-29')
        self.assertEqual(report['summary']['sold'],2)
        self.assertEqual(report['summary']['sales_amount'],23000)
        self.assertEqual(len(report['rows']),2)
        revenue=report['sales_revenue']
        self.assertEqual((revenue['resets']['count'],revenue['resets']['amount']),(2,12000))
        self.assertEqual((revenue['total']['count'],revenue['total']['amount']),(4,35000))
        self.assertEqual(len({r['id'] for r in revenue['total']['records']}),4)
        for key in ['breached','funded','still_phase1']:
            self.assertEqual(report['summary'][key],0)

    def test_unknown_reset_fee_is_not_silently_zero(self):
        report=build_report([dict(id='r',trader_id='t',created_at='2026-12-01T00:00:00Z',status='approved',purchase_type='reset')],[],'','')
        self.assertIsNone(report['sales_revenue']['resets']['amount'])
        self.assertIsNone(report['sales_revenue']['total']['amount'])
