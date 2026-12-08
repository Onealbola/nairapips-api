"""Show current trader referral withdrawals beside legacy affiliate requests.

NP2 retains its own reservation ledger; never copy requests into legacy tables or
mark their commissions paid through the legacy commission-ID workflow.
"""
from datetime import datetime,timezone
from decimal import Decimal
from uuid import UUID
from flask import request,jsonify

RELEASE='referral-payout-admin-20261208'
PREFIX='np2:'
OPEN={'pending','approved','processing'}
TRANSITIONS={'pending':{'approved','paid','rejected'},'approved':{'paid','rejected'},'processing':{'paid','rejected'}}


def uuid_text(value):
    return str(UUID(str(value)))


class ReferralPayoutStore:
    def __init__(self,db):self.db=db
    def pending_alerts(self,table):
        fields='id,trader_id,amount,created_at' if table=='np2_referral_payout_requests' else 'id,partner_name,amount,created_at'
        result=self.db.table(table).select(fields,count='exact').eq('status','pending').order('created_at',desc=True).limit(20).execute()
        if result.count is None:raise ValueError('Pending count unavailable')
        return result.count,result.data or []
    def rows(self,table,limit,status='',code=''):
        query=self.db.table(table).select('*').order('created_at',desc=True)
        if status:query=query.eq('status',status)
        if code:
            if table=='affiliate_payout_requests':query=query.eq('partner_code',code)
            else:
                profiles=self.db.table('np2_referral_profiles').select('id').eq('code',code).execute().data or []
                if not profiles:return []
                query=query.in_('profile_id',[p['id'] for p in profiles])
        return query.limit(limit).execute().data or []
    def many(self,table,ids,fields):
        valid=[]
        for value in set(str(v) for v in ids if v):
            try:valid.append(uuid_text(value))
            except (ValueError,TypeError):continue
        out={}
        for start in range(0,len(valid),100):
            rows=self.db.table(table).select(fields).in_('id',valid[start:start+100]).execute().data or []
            out.update({str(row['id']):row for row in rows})
        return out
    def one(self,id):
        rows=self.db.table('np2_referral_payout_requests').select('*').eq('id',id).limit(1).execute().data or []
        return rows[0] if len(rows)==1 else None
    def change(self,row,status):
        query=self.db.table('np2_referral_payout_requests').update({'status':status,'updated_at':datetime.now(timezone.utc).isoformat()}).eq('id',row['id']).eq('status',row['status'])
        if row.get('updated_at'):query=query.eq('updated_at',row['updated_at'])
        return query.execute().data or []


def normalise(row,profiles,traders):
    out=dict(row)
    profile=profiles.get(str(row.get('profile_id')),{})
    trader=traders.get(str(row.get('trader_id')),{})
    out.update(id=PREFIX+str(row['id']),request_id=str(row['id']),source='trader_referral',partner_code=profile.get('code') or '—',partner_name=trader.get('name') or 'Trader record unavailable',partner_email=trader.get('email') or '',partner_phone=trader.get('phone') or '')
    return out


def install(app,ns,store=None):
    if store is None:store=ReferralPayoutStore(ns.get('supabase_admin') or ns['supabase'])
    legacy_update=app.view_functions['update_affiliate_payout_request']
    def fail(message,status):return jsonify(success=False,error=message,release=RELEASE),status
    def authorised():return ns['_require_admin']()
    def alerts():
        staff,error=authorised()
        if error is not None:return error
        try:
            total=0;items=[]
            for table,source in [('np2_referral_payout_requests','trader_referral'),('affiliate_payout_requests','affiliate')]:
                count,rows=store.pending_alerts(table);total+=count
                traders=store.many('traders',[r.get('trader_id') for r in rows],'id,name') if source=='trader_referral' else {}
                for row in rows:
                    items.append(dict(id=(PREFIX if source=='trader_referral' else 'affiliate:')+str(row['id']),name=traders.get(str(row.get('trader_id')),{}).get('name') or row.get('partner_name') or 'Trader',amount=row.get('amount'),created_at=row.get('created_at'),source=source))
            items.sort(key=lambda row:str(row.get('created_at') or ''),reverse=True)
            return jsonify(success=True,data={'pending_count':total,'requests':items[:20]})
        except Exception:return fail('Pending referral requests could not be verified.',503)
    app.add_url_rule('/admin/referral-payout-alerts','referral_payout_alerts',alerts,methods=['GET'])
    def listing():
        if request.method=='OPTIONS':return jsonify(success=True)
        staff,error=authorised()
        if error is not None:return error
        try:
            limit=max(1,min(int(request.args.get('limit') or 500),2000))
        except ValueError:return fail('A numeric request limit is required.',400)
        status=str(request.args.get('status') or '').strip().lower()
        code=str(request.args.get('partner_code') or request.args.get('code') or '').strip().upper()
        try:
            legacy=store.rows('affiliate_payout_requests',limit,status,code)
            current=store.rows('np2_referral_payout_requests',limit,status,code)
            profiles=store.many('np2_referral_profiles',[r.get('profile_id') for r in current],'id,trader_id,code')
            traders=store.many('traders',[r.get('trader_id') for r in current],'id,name,email,phone')
            rows=[dict(r,source='affiliate') for r in legacy]+[normalise(r,profiles,traders) for r in current]
            rows.sort(key=lambda r:str(r.get('created_at') or ''),reverse=True)
            return jsonify(success=True,data={'requests':rows[:limit]},release=RELEASE)
        except Exception:
            return fail('Referral and affiliate withdrawal requests could not be verified. Please retry.',503)
    def update():
        if request.method=='OPTIONS':return jsonify(success=True)
        staff,error=authorised()
        if error is not None:return error
        data=request.get_json(silent=True) or {}
        rid=str(data.get('id') or '')
        if not rid.startswith(PREFIX):return legacy_update()
        try:rid=uuid_text(rid[len(PREFIX):])
        except (ValueError,TypeError):return fail('Invalid referral withdrawal request ID.',400)
        target=str(data.get('status') or '').strip().lower()
        if target not in {'approved','paid','rejected'}:return fail('Choose approved, paid or rejected.',400)
        try:
            row=store.one(rid)
            if not row:return fail('Referral withdrawal request not found.',404)
            amount=Decimal(str(row.get('amount')))
            if not amount.is_finite() or amount<=0:return fail('The saved withdrawal amount requires review.',409)
            current=str(row.get('status') or '').lower()
            if current==target:return jsonify(success=True,data=[dict(row,id=PREFIX+rid)],unchanged=True)
            if target not in TRANSITIONS.get(current,set()):return fail('This withdrawal is already final or its status changed. Refresh the list.',409)
            profiles=store.many('np2_referral_profiles',[row.get('profile_id')],'id,trader_id,code')
            profile=profiles.get(str(row.get('profile_id')))
            if not profile or str(profile.get('trader_id'))!=str(row.get('trader_id')):return fail('The referral request owner could not be verified.',409)
            changed=store.change(row,target)
            if len(changed)!=1:return fail('Another administrator changed this request. Refresh before reviewing it.',409)
        except Exception:
            return fail('The referral withdrawal update was not confirmed. Refresh its status before retrying.',503)
        # Existing audit helper records the authenticated staff identity, not client-supplied names.
        ns['_audit_safe']('affiliates','referral_payout_'+target,str(data.get('admin_note') or '')[:1000],staff,rid)
        return jsonify(success=True,data=[dict(changed[0],id=PREFIX+rid)],release=RELEASE)
    app.view_functions['affiliate_payout_requests']=listing
    app.view_functions['update_affiliate_payout_request']=update
