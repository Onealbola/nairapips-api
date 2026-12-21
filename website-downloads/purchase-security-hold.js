/* Held evidence remains visible; it is never presented as an assignable purchase. */
(function(){
 'use strict';
 if(window.npPurchaseSecurityHoldInstalled)return;
 window.npPurchaseSecurityHoldInstalled=true;
 function held(row){return !!row&&(['security_hold'].includes(String(row.status||'').toLowerCase())||String(row.payment_status||'').toLowerCase()==='security_hold'||row.archive_reason==='security_incident_20261221');}
 function purchase(id){return (typeof SESSION==='object'&&Array.isArray(SESSION.purchases)?SESSION.purchases:[]).find(row=>String(row.id)===String(id));}
 function apply(){
  document.querySelectorAll('button[onclick]').forEach(button=>{
   const match=/^\s*(?:approveAndAssign|repairApprovedPurchaseAssignmentV146)\(\s*("(?:[^"\\]|\\.)*")/.exec(button.getAttribute('onclick')||'');
   if(!match)return;
   let id;try{id=JSON.parse(match[1]);}catch(_){return;}
   if(!held(purchase(id)))return;
   const label=document.createElement('span');label.className='tag tag-red';label.textContent='SECURITY REVIEW · ASSIGNMENT BLOCKED';
   button.replaceWith(label);
  });
 }
 for(const name of ['approveAndAssign','repairApprovedPurchaseAssignmentV146']){
  const original=window[name];if(typeof original!=='function')continue;
  window[name]=function(id,...args){
   if(held(purchase(id))){if(typeof toast==='function')toast('This purchase is on security hold. Approval and account assignment are blocked.','error');return;}
   return original.call(this,id,...args);
  };
 }
 if(typeof renderPurchases==='function'){
  const original=renderPurchases;
  renderPurchases=function(...args){const result=original.apply(this,args);apply();return result;};
 }
 apply();
})();
