import copy,unittest
from unittest.mock import Mock
from flask import Flask,jsonify,request
from referral_payout_admin import install,PREFIX,ReferralPayoutStore
RID='00000000-0000-4000-8000-000000000001'
PID='00000000-0000-4000-8000-000000000002'
TID='00000000-0000-4000-8000-000000000003'
class Store:
 def __init__(self):
  self.current=[dict(id=RID,profile_id=PID,trader_id=TID,amount='7200.00',status='pending',created_at='2026-12-07T08:18:14Z',updated_at='2026-12-07T08:18:14Z')]
  self.legacy=[dict(id='legacy-id',partner_name='Legacy partner',amount=5000,status='pending',created_at='2026-12-06T08:00:00Z')]
  self.profiles={PID:dict(id=PID,trader_id=TID,code='EXAMPLE')};self.traders={TID:dict(id=TID,name='Example Trader',email='example@example.invalid')};self.writes=[];self.fail=False;self.conflict=False
 def rows(self,table,limit,status='',code=''):
  if self.fail:raise TimeoutError()
  rows=self.current if table=='np2_referral_payout_requests' else self.legacy
  return copy.deepcopy([r for r in rows if not status or r['status']==status][:limit])
 def pending_alerts(self,table):
  rows=self.rows(table,1000,'pending');return len(rows),rows[:20]
 def many(self,table,ids,fields):return copy.deepcopy(self.profiles if table=='np2_referral_profiles' else self.traders)
 def one(self,id):return copy.deepcopy(next((r for r in self.current if r['id']==id),None))
 def change(self,row,status):
  if self.conflict:return []
  self.writes.append((row['id'],status));self.current[0]['status']=status
  return copy.deepcopy(self.current)
class Tests(unittest.TestCase):
 def setUp(self):
  self.app=Flask(__name__);self.store=Store();self.legacy=Mock(side_effect=lambda:jsonify(success=True,legacy=True))
  self.app.add_url_rule('/affiliate_payout_requests','affiliate_payout_requests',lambda:jsonify(old=True))
  self.app.add_url_rule('/update_affiliate_payout_request','update_affiliate_payout_request',lambda:self.legacy(),methods=['POST'])
  self.audit=Mock()
  def auth():return (dict(id=1,name='Authenticated staff'),None) if request.headers.get('Authorization')=='fixture' else (None,(jsonify(success=False),401))
  install(self.app,{'_require_admin':auth,'_audit_safe':self.audit},self.store);self.client=self.app.test_client()
 def get(self,path='/affiliate_payout_requests'):return self.client.get(path,headers={'Authorization':'fixture'})
 def update(self,status,id=PREFIX+RID):return self.client.post('/update_affiliate_payout_request',headers={'Authorization':'fixture'},json={'id':id,'status':status,'admin_name':'Spoofed'})
 def test_global_alerts_count_pending_only_without_bank_details_or_writes(self):
  self.store.current[0]['account_number']='SECRET BANK';self.store.legacy.append(dict(id='paid',status='paid',amount=9000))
  result=self.get('/admin/referral-payout-alerts');self.assertEqual(result.status_code,200)
  self.assertEqual(result.json['data']['pending_count'],2)
  self.assertEqual(result.json['data']['requests'][0]['name'],'Example Trader')
  self.assertNotIn('SECRET BANK',result.text);self.assertNotIn('account_number',result.text);self.assertEqual(self.store.writes,[])
 def test_alerts_fail_closed_and_require_authentication(self):
  self.assertEqual(self.client.get('/admin/referral-payout-alerts').status_code,401)
  self.store.fail=True;self.assertEqual(self.get('/admin/referral-payout-alerts').status_code,503)
 def test_current_saved_request_is_visible_with_exact_owner_and_disjoint_source_id(self):
  r=self.get();self.assertEqual(r.status_code,200);rows=r.json['data']['requests'];self.assertEqual(len(rows),2)
  self.assertEqual(rows[0]['id'],PREFIX+RID);self.assertEqual(rows[0]['amount'],'7200.00');self.assertEqual(rows[0]['partner_name'],'Example Trader');self.assertEqual(rows[0]['partner_code'],'EXAMPLE');self.assertEqual(rows[1]['id'],'legacy-id');self.assertEqual(self.store.writes,[])
 def test_list_failure_is_not_successful_empty_requests(self):
  self.store.fail=True;r=self.get();self.assertEqual(r.status_code,503);self.assertFalse(r.json['success']);self.assertNotIn('data',r.json)
 def test_security_hold_cannot_be_approved_or_marked_paid(self):
  self.store.current[0]['status']='security_hold'
  for target in ('approved','paid'):
   self.assertEqual(self.update(target).status_code,409)
  self.assertEqual(self.store.writes,[])
 def test_both_read_and_update_require_admin(self):
  self.assertEqual(self.client.get('/affiliate_payout_requests').status_code,401)
  self.assertEqual(self.client.post('/update_affiliate_payout_request',json={'id':PREFIX+RID,'status':'paid'}).status_code,401);self.assertEqual(self.store.writes,[])
 def test_approve_paid_reject_operate_only_on_exact_current_request_and_authenticated_audit(self):
  for status in ('approved','paid','rejected'):
   self.setUp();r=self.update(status);self.assertEqual(r.status_code,200,r.json);self.assertEqual(self.store.writes,[(RID,status)]);self.legacy.assert_not_called()
   self.assertEqual(self.audit.call_args.args[3]['name'],'Authenticated staff');self.assertEqual(self.store.legacy[0]['status'],'pending')
 def test_paid_and_rejected_cannot_be_reopened_or_reversed(self):
  for state in ('paid','rejected'):
   for target in ('approved','paid','rejected'):
    self.setUp();self.store.current[0]['status']=state;r=self.update(target)
    self.assertEqual(r.status_code,200 if target==state else 409);self.assertEqual(self.store.writes,[])
 def test_conflicting_status_change_returns_409_without_false_success(self):
  self.store.conflict=True;self.assertEqual(self.update('paid').status_code,409);self.audit.assert_not_called()
 def test_missing_or_mismatched_owner_blocks_mutation(self):
  self.store.profiles[PID]['trader_id']='other';self.assertEqual(self.update('paid').status_code,409);self.assertEqual(self.store.writes,[])
 def test_invalid_source_id_and_unknown_request_do_not_fall_back_to_legacy(self):
  self.assertEqual(self.update('paid',PREFIX+'bad').status_code,400)
  self.assertEqual(self.update('paid',PREFIX+'00000000-0000-4000-8000-000000000099').status_code,404);self.legacy.assert_not_called()
 def test_legacy_action_is_preserved(self):
  self.assertTrue(self.update('paid','legacy-id').json['legacy']);self.legacy.assert_called_once();self.assertEqual(self.store.writes,[])
 def test_no_silent_limit_or_status_filter_errors(self):
  self.assertEqual(self.get('/affiliate_payout_requests?limit=bad').status_code,400)
  self.store.current[0]['status']='paid';self.assertEqual(len(self.get('/affiliate_payout_requests?status=pending').json['data']['requests']),1)
 def test_compare_and_swap_uses_saved_status_and_version(self):
  query=Mock();query.update.return_value=query;query.eq.return_value=query;query.execute.return_value.data=[]
  db=Mock();db.table.return_value=query
  ReferralPayoutStore(db).change(self.store.current[0],'paid')
  self.assertIn(('status','pending'),[c.args for c in query.eq.call_args_list]);self.assertIn(('updated_at','2026-12-07T08:18:14Z'),[c.args for c in query.eq.call_args_list]);db.table.assert_called_once_with('np2_referral_payout_requests')

class PermissionTests(unittest.TestCase):
 def test_current_affiliates_view_edit_owner_permissions_are_preserved(self):
  from staff_access import install as install_access
  app=Flask(__name__);store=Store()
  app.add_url_rule('/affiliate_payout_requests','affiliate_payout_requests',lambda:jsonify(old=True))
  app.add_url_rule('/update_affiliate_payout_request','update_affiliate_payout_request',lambda:jsonify(legacy=True),methods=['POST'])
  class StaffStore:
   def read(self,id=None):return dict(id=int(id),name='Staff',role='support',status='active',permissions={'affiliates':'view' if int(id)==1 else 'edit'})
  def token():
   who=request.headers.get('Authorization')
   if who=='owner':return dict(id='bootstrap-super-admin',role='super_admin')
   if who in ('view','edit'):return dict(id=1 if who=='view' else 2)
  ns={'_request_admin_auth':token,'_audit_safe':Mock()}
  install_access(app,ns,StaffStore());install(app,ns,store);client=app.test_client()
  self.assertEqual(client.get('/affiliate_payout_requests').status_code,401)
  self.assertEqual(client.get('/admin/referral-payout-alerts').status_code,401)
  self.assertEqual(client.get('/admin/referral-payout-alerts',headers={'Authorization':'view'}).status_code,200)
  self.assertEqual(client.get('/affiliate_payout_requests',headers={'Authorization':'view'}).status_code,200)
  self.assertEqual(client.post('/update_affiliate_payout_request',headers={'Authorization':'view'},json={'id':PREFIX+RID,'status':'approved'}).status_code,403)
  self.assertEqual(store.writes,[])
  self.assertEqual(client.post('/update_affiliate_payout_request',headers={'Authorization':'edit'},json={'id':PREFIX+RID,'status':'approved'}).status_code,200)
