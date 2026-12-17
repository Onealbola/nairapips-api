/* Verify the exact payout's complete purchase ledger before Admin approval. */
(function(){
 if(window.NP_PAYOUT_CYCLE_VERIFICATION_RELEASE||typeof npCyclePreflight!=='function')return;
 window.NP_PAYOUT_CYCLE_VERIFICATION_RELEASE='payout-cycle-verification-20261216-v1';
 const apply=npCycleApply;
 npCycleApply=function(){
  const result=apply();
  if(!npCycleFresh())document.querySelectorAll('[data-cycle-action]').forEach(el=>{
   if(el.dataset.cycleKind==='renewal')return;
   const info=npCycleProgressState().data?.payouts?.[el.dataset.cycleAction];
   el.disabled=!!info?.blocked;
   el.title=info?.blocked?info.reason:'This exact payout will be verified before approval or payment.';
  });
  return result;
 };
 npCyclePreflight=async function(id){
  const token=SESSION.token,admin=String(SESSION.admin?.id||'');
  if(!token)throw Error('Admin authentication is required. Sign in again.');
  const controller=new AbortController();let timer;
  try{
   const work=(async()=>{
    const response=await fetch(API_URL+'/admin/funded_cycle_progress?payout_id='+encodeURIComponent(id),{
     method:'GET',headers:{Authorization:'Bearer '+token},cache:'no-store',signal:controller.signal});
    const body=await response.json();
    if(SESSION.token!==token||String(SESSION.admin?.id||'')!==admin)throw Error('Admin session changed. Refresh before approving.');
    if(!response.ok||body.success!==true)throw Error(body.error||'This payout could not be verified. Retry verification before authorizing payment.');
    const info=body.data?.payouts?.[String(id)];
    const purchase=body.data?.purchases?.find(p=>String(p.purchase_id)===String(info?.purchase_id));
    if(!info||!purchase||purchase.verified!==true)throw Error('This payout’s complete purchase cycle history requires review.');
    if(info.blocked)throw Error(info.reason||'This payout is blocked by its purchased cycle rules.');
    return true;
   })();
   return await Promise.race([work,new Promise((_resolve,reject)=>{timer=setTimeout(()=>{controller.abort();reject(Error('Verification of this payout timed out. No approval was sent; please retry.'));},20000);})]);
  }finally{clearTimeout(timer);}
 };
 npCycleApply();
})();
