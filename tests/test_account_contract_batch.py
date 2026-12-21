import copy
import unittest
from unittest.mock import Mock
from account_reporting import refresh_lifecycle
from tests.test_package_account_rules import BindingTests


class ContractBatchTests(unittest.TestCase):
    def setUp(self):
        self.accounts=[];self.purchases=[];self.contracts=[]
        for _ in range(2):
            fixture=BindingTests();fixture.setUp()
            account=dict(fixture.account,account_status='assigned_active',target_percent=8,dd_limit_percent=10)
            self.accounts.append(account)
            self.contracts.append(fixture.contract)
            self.purchases.append(dict(id=account['purchase_id'],trader_id=account['trader_id'],
                package_contract_id=account['package_contract_id'],max_drawdown=20))
        self.http=Mock()
        def get(url,**kwargs):
            return Mock(json=lambda:copy.deepcopy(self.contracts if url.endswith('np_package_contracts') else self.purchases))
        self.http.get.side_effect=get

    def run_report(self):
        return refresh_lifecycle({a['id']:a for a in self.accounts},self.http,
                                 'https://database.invalid','private-fixture',fresh_rows=self.accounts)[0]

    def test_one_contract_read_for_multiple_accounts_and_validation_is_retained(self):
        rows=self.run_report()
        self.assertEqual([rows[a['id']]['trading_rule_snapshot_status'] for a in self.accounts],['verified','verified'])
        calls=[call for call in self.http.get.call_args_list if call.args[0].endswith('np_package_contracts')]
        self.assertEqual(len(calls),1)
        self.assertEqual(calls[0].kwargs['params']['id'],
                         'in.('+','.join(sorted(c['id'] for c in self.contracts))+')')
        self.assertEqual(calls[0].kwargs['timeout'],(2,4))

    def test_missing_or_wrong_owner_contract_is_not_replaced_with_plan_rules(self):
        self.contracts.pop()
        rows=self.run_report()
        self.assertEqual(rows[self.accounts[0]['id']]['trading_rule_snapshot_status'],'verified')
        self.assertEqual(rows[self.accounts[1]['id']]['trading_rule_snapshot_status'],'repair_required')
        self.assertEqual(sum(call.args[0].endswith('np_package_contracts') for call in self.http.get.call_args_list),1)

    def test_batch_failure_does_not_label_unavailable_contracts_verified(self):
        self.http.get.side_effect=TimeoutError('fixture unavailable')
        rows=self.run_report()
        for account in self.accounts:
            self.assertNotEqual(rows[account['id']]['trading_rule_snapshot_status'],'verified')
        self.http.get.assert_called_once()
