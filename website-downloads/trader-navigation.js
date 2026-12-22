/* Shared, non-blocking portfolio reads for mobile navigation. */
(function(){
'use strict';
if(window.NP_TRADER_NAVIGATION_RELEASE||typeof loadTraderModuleData!=='function')return;
window.NP_TRADER_NAVIGATION_RELEASE='mobile-navigation-20261222';
// Carry the live session via HTTPS POST; separate origins cannot share storage.
const navigate=setTab;
window.setTab=function(name,...args){
 if(name!=='referrals')return navigate.call(this,name,...args);
 const tid=String(SESSION.data?.trader?.id||SESSION.trader?.id||''),token=String(SESSION.auth_token||'');
 if(!tid||!token){toast('Please sign in again to open Referrals.','err');return;}
 const form=document.createElement('form');form.method='POST';form.action=API+'/dashboard/referral.html';form.hidden=true;
 for(const [name,value] of Object.entries({trader_id:tid,auth_token:token})){
  const field=document.createElement('input');field.type='hidden';field.name=name;field.value=value;form.append(field);
 }
 document.body.append(form);form.submit();
};
const reads=new Map(),fetchCore=safeFetchJson;
const readPaths=new Set(['/trader_accounts','/private_offers_for_trader','/trader_reset_opportunities','/trader_previous_reset_actions','/trader_announcements','/trader_commerce_bootstrap_v144']);
window.safeFetchJson=function(url,options={},...args){
 let parsed;try{parsed=new URL(url,location.href)}catch{return fetchCore.call(this,url,options,...args)}
 if(String(options.method||'GET').toUpperCase()!=='GET'||options.signal||parsed.origin!==new URL(API).origin||!readPaths.has(parsed.pathname))return fetchCore.call(this,url,options,...args);
 parsed.searchParams.delete('_t');if(/^\d{10,}$/.test(parsed.searchParams.get('fresh')||''))parsed.searchParams.delete('fresh');parsed.searchParams.sort();
 const key=identity()+'|'+parsed.href+'|'+JSON.stringify(options.headers||{});
 if(reads.has(key))return reads.get(key);
 const task=Promise.resolve().then(()=>fetchCore.call(this,url,options,...args)).finally(()=>{if(reads.get(key)===task)reads.delete(key)});
 reads.set(key,task);return task;
};
const mobileStyle=document.createElement('style');
mobileStyle.textContent='@media(max-width:900px){.app .card,.app .vault,.app .stat,.app .plan-card,.modal-bg{backdrop-filter:none!important;-webkit-backdrop-filter:none!important}.app .btn,.app .nav-item{touch-action:manipulation}}';
document.head.append(mobileStyle);
const group=['dashboard','accounts','mt5vault','progress'],original=loadTraderModuleData;
let owner='',pending=null,last=0,optional=null,optionalLast=0;
const identity=()=>String(SESSION.data?.trader?.id||'')+'|'+String(SESSION.auth_token||'');
function paint(key){
 if(identity()!==key||document.hidden||!group.includes(SESSION.currentTab)||document.querySelector('.modal-bg'))return;
 const active=document.activeElement;
 if(active?.matches('input,textarea,select,[contenteditable=true]'))return;
 renderApp();
}
function extras(t,key){
 if(optional||Date.now()-optionalLast<30000)return;
 const tid=t.id,authQS='';
 optional=Promise.all([
  safeFetchJson(API+'/private_offers_for_trader?trader_id='+encodeURIComponent(tid)+'&email='+encodeURIComponent(t.email||'')+'&phone='+encodeURIComponent(t.phone||'')+'&account_reference='+encodeURIComponent(t.account_reference||'')+'&fresh='+Date.now(),{cache:'no-store'},6500,true).catch(()=>({offers:[]})),
  safeFetchJson(API+'/trader_reset_opportunities?trader_id='+encodeURIComponent(tid)+'&_t='+Date.now(),{cache:'no-store'},7000,false).catch(()=>({opportunity:null})),
  safeFetchJson(API+'/trader_previous_reset_actions?trader_id='+encodeURIComponent(tid)+'&_t='+Date.now(),{cache:'no-store'},8000,false).catch(()=>({actions:[]}))
 ]).then(([offerResponse,resetResponse,previousResetResponse])=>{
  if(identity()!==key)return;
      const serverPrimary = resetResponse && (resetResponse.opportunity || resetResponse.data?.opportunity) || null;
      const serverRows = resetResponse && (
        resetResponse.opportunities || resetResponse.data?.opportunities
      ) || (serverPrimary ? [serverPrimary] : []);

      SESSION.resetOpportunities = npMergeResetOpportunities(serverRows);
      SESSION.resetOpportunity = SESSION.resetOpportunities[0] || serverPrimary || null;
      SESSION.resetAuthorityRelease = resetResponse?.release || resetResponse?.data?.release || '';
      SESSION.resetAuthorityDiagnostics = resetResponse?.diagnostics || resetResponse?.data?.diagnostics || [];
      SESSION.resetAuthorityError = resetResponse?.success===false
        ? String(resetResponse?.error||resetResponse?.message||'Recovery authority endpoint failed')
        : '';

      const optionalPreviousRows = (
        previousResetResponse?.actions
        || previousResetResponse?.data?.actions
        || []
      ).filter(Boolean);

      // /trader_bootstrap is primary. Optional endpoint failure must never
      // erase a valid reset card already delivered by bootstrap.
      if(optionalPreviousRows.length){
        const byAccount=new Map(
          (SESSION.previousResetActions||[]).map(a=>[
            String(a.account_id||a.source_account_id||''),
            a
          ])
        );
        optionalPreviousRows.forEach(a=>{
          const id=String(a.account_id||a.source_account_id||'');
          if(id) byAccount.set(id,a);
        });
        SESSION.previousResetActions=[...byAccount.values()];
      }
      SESSION.previousResetRelease = (
        previousResetResponse?.release
        || previousResetResponse?.data?.release
        || SESSION.previousResetRelease
        || SESSION.data?.previous_reset_release
        || ''
      );

      const incomingOffers = Array.isArray(offerResponse)
        ? offerResponse
        : (offerResponse && (offerResponse.offers || offerResponse.data || [])) || [];

      // Keep the dedicated private-offer endpoint as the offer authority.
      // Do not clear a previously loaded offer merely because another dashboard
      // refresh response omitted the offers collection.
      if(incomingOffers.length || !(SESSION.offers||[]).length){
        SESSION.offers = incomingOffers;
      }

  optionalLast=Date.now();paint(key);
 }).finally(()=>{if(owner===key)optional=null});
}
window.loadTraderModuleData=function(tab){
 if(!group.includes(tab))return original.apply(this,arguments);
 const t=SESSION.data?.trader||{},tid=t.id,key=identity();
 if(!tid)return Promise.resolve();
 if(owner!==key){owner=key;pending=null;optional=null;last=0;optionalLast=0;}
 if(pending)return pending;
 SESSION.moduleLoaded=SESSION.moduleLoaded||{};SESSION.moduleLoading=SESSION.moduleLoading||{};
 if(Date.now()-last<30000&&!group.some(name=>SESSION.moduleLoaded[name]===false))return Promise.resolve();
 group.forEach(name=>SESSION.moduleLoading[name]=true);
 // Optional requests start only after the account read, so they cannot take its connection slots.
 pending=(async()=>{
  const j=await safeFetchJson(API+'/trader_accounts?trader_id='+encodeURIComponent(tid)+'&limit=200',{},12000,true);
  if(identity()!==key)return;
  if(j?.success===false)throw Error(j.error||'Accounts could not be refreshed');
      let rows = Array.isArray(j) ? j : (j.data || j.trader_accounts || j.accounts || []);
      rows = rows.filter(a => String(a.trader_id||'') === String(tid));
      if(rows.length){
        SESSION.allAccounts = npMergeAccountRows(
          SESSION.allAccounts||[],
          SESSION.data?.pending_replacements||[],
          rows,
          // Bootstrap current_account is the server-authoritative live lifecycle.
          // Merge it LAST so the delayed trader_accounts refresh cannot overwrite
          // a freshly assigned/reset MT5 with an older/stale copy of the same row.
          SESSION.data?.current_account ? [SESSION.data.current_account] : []
        );
        // The raw trader_accounts endpoint contains history rows but not virtual
        // reset placeholders. Re-merge bootstrap pending replacements after it
        // refreshes so the selector cannot lose WAITING FOR FRESH MT5.
        SESSION.allAccounts = npMergeAccountRows(
          SESSION.allAccounts||[],
          SESSION.data?.pending_replacements||[]
        );
        const authorityId=String(SESSION.lifecycleAccountId||SESSION.data?.current_account?.id||'');
        const exact=authorityId ? rows.find(a=>String(a.id||'')===authorityId) : null;
        if(exact) SESSION.data.current_account={...(SESSION.data.current_account||{}),...exact};
        npApplyAccountDisplaySafety();
  npEnforceFundedAuthorityLockV142();
        npFinalFundedWaitingCleanupV141();
      }


  last=Date.now();group.forEach(name=>SESSION.moduleLoaded[name]=true);
  paint(key);extras(t,key);
 })().finally(()=>{if(owner===key){pending=null;group.forEach(name=>SESSION.moduleLoading[name]=false)}});
 return pending;
};
})();
