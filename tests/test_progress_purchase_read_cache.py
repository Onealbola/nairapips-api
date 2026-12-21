import unittest
from unittest.mock import Mock
from flask import Flask
from progress_lifecycle import install, PREFIX, managed_id


class PurchaseReadCacheTests(unittest.TestCase):
    def setUp(self):
        self.app=Flask(__name__)
        source=PREFIX+'ngn-500000:basic'
        self.purchase=dict(id='purchase-one',trader_id='owner-one',plan_id=managed_id(source),
                           journey_source=source,challenge_journey=['phase1','phase2','funded'])
        self.account=dict(id='account-one',purchase_id='purchase-one',trader_id='owner-one',
                          journey_source=source,stage='phase1',account_status='assigned_active')
        self.read=Mock(return_value=[self.purchase])
        self.runtime={'_journey_for_lifecycle':lambda *a:('phase1','funded'),
                      '_next_stage_for_lifecycle':lambda *a:'funded',
                      '_journey_source_value':lambda *a:['phase1','funded'],
                      '_assign_mt5_to_trader':Mock(), '_np_v214_rows':self.read,
                      '_normalize_lifecycle_stage':lambda stage:stage}
        install(self.runtime)

    def test_reuses_exact_purchase_only_within_one_read_request(self):
        with self.app.test_request_context('/'):
            self.assertEqual(self.runtime['_journey_for_lifecycle'](self.account),('phase1','phase2','funded'))
            self.assertEqual(self.runtime['_next_stage_for_lifecycle']('phase1',self.account),'phase2')
            self.read.assert_called_once()
        with self.app.test_request_context('/'):
            self.runtime['_journey_for_lifecycle'](self.account)
        self.assertEqual(self.read.call_count,2)

    def test_complete_owner_matched_batch_record_avoids_another_lookup(self):
        with self.app.test_request_context('/'):
            self.runtime['_journey_for_lifecycle'](self.account,self.purchase)
            self.assertEqual(self.runtime['_next_stage_for_lifecycle']('phase1',self.account),'phase2')
        self.read.assert_not_called()

    def test_wrong_owner_or_partial_record_cannot_seed_the_cache(self):
        for purchase in [dict(self.purchase,trader_id='other-owner'),
                         {k:v for k,v in self.purchase.items() if k!='journey_source'}]:
            self.read.reset_mock()
            with self.app.test_request_context('/'):
                self.runtime['_journey_for_lifecycle'](self.account,purchase)
                self.assertEqual(self.runtime['_next_stage_for_lifecycle']('phase1',self.account),'phase2')
            self.read.assert_called_once()

    def test_mutations_and_forced_entitlement_proofs_still_read_fresh(self):
        with self.app.test_request_context('/',method='POST'):
            self.runtime['_journey_for_lifecycle'](self.account)
            self.runtime['_next_stage_for_lifecycle']('phase1',self.account)
        self.assertEqual(self.read.call_count,2)
        self.read.reset_mock()
        with self.app.test_request_context('/'):
            self.runtime['_journey_for_lifecycle'](self.account,self.purchase)
            self.runtime['_np_progress_phase2_entitlement'](self.account)
            self.runtime['_np_progress_phase2_entitlement'](self.account)
        self.assertEqual(self.read.call_count,2)
