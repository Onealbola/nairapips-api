/* Keep reset-price availability explicit; never substitute a historical fee. */
(function(){
'use strict';
if(typeof npFetchResetPriceV153!=='function'||window.NP_RESET_PRICE_AVAILABILITY)return;
window.NP_RESET_PRICE_AVAILABILITY='2026-12-05';
const failures=new Map();
const identity=()=>String(SESSION.data?.trader?.id||SESSION.trader?.id||'')+'|'+String(SESSION.auth_token||'');
const key=id=>identity()+'|'+String(id);
let selected='';
const read=safeFetchJson;
window.safeFetchJson=async function(url,...args){
 if(!String(url).includes('/trader/reset_price_v153?'))return read.call(this,url,...args);
 const id=new URL(url,location.href).searchParams.get('account_id'),owner=identity();
 try{const result=await read.call(this,url,...args);if(result?.success===false)throw Error(result.error||result.message||'Reset price temporarily unavailable');if(owner===identity())failures.delete(key(id));return result;}
 catch(error){
  if(owner===identity()){
   const unavailable=/Reset is not available for this plan/i.test(error.message||'');
   failures.set(key(id),{unavailable,until:Date.now()+(unavailable?60000:5000)});
   if(unavailable&&SESSION.currentTab==='dashboard')setTimeout(()=>renderApp(),0);
  }
  throw error;
 }
};
const fetchPrice=npFetchResetPriceV153;
window.npFetchResetPriceV153=function(id,...args){const failure=failures.get(key(id));if(failure&&failure.until>Date.now())return Promise.resolve(0);return fetchPrice.call(this,id,...args);};
if(typeof npPreviousResetActions==='function'){
 const actions=npPreviousResetActions;window.npPreviousResetActions=function(...args){return actions.apply(this,args).filter(action=>{const failure=failures.get(key(action.account_id||action.source_account_id));return !(String(action.code||'').toUpperCase()==='PAYMENT_REQUIRED'&&failure?.unavailable&&failure.until>Date.now());});};
}
const button=npResetActionButtonHtml;
window.npResetActionButtonHtml=function(id,...args){
 const failure=failures.get(key(id)),action=typeof npPreviousResetActionForAccount==='function'?npPreviousResetActionForAccount(id):null;
 if(failure?.unavailable&&failure.until>Date.now()&&action?.code==='PAYMENT_REQUIRED')return '<button class="btn btn-sm" disabled title="Resets are disabled in the current plan settings">Reset unavailable for this plan</button>';
 return button.call(this,id,...args);
};
const open=npOpenResetPayment;
window.npOpenResetPayment=async function(id,...args){selected=String(id);return open.call(this,id,...args);};
const notify=toast;
window.toast=function(message,...args){
 if(String(message).includes('Could not verify the current reset price')&&failures.get(key(selected))?.unavailable)message='Reset is unavailable under the current plan settings. Contact support for available options.';
 return notify.call(this,message,...args);
};
})();
