/* Current checkout terms, including configured caps and optional paid resets. */
(function(){
'use strict';
if(window.NP_CHECKOUT_TERMS_RELEASE||typeof npBuyerLoad!=='function')return;
window.NP_CHECKOUT_TERMS_RELEASE='checkout-terms-20261222-visible-receipt';
// Keep the original receipt controls visible while the longer terms scroll.
function checkoutLayout(){
 const input=document.getElementById('pur-file'),button=document.getElementById('pur-submit');
 const modal=input?.closest('.modal-card');
 if(!modal||!button||modal.hasAttribute('data-receipt-layout'))return;
 modal.dataset.receiptLayout='';
 if(!document.getElementById('np-checkout-layout')){
  const style=document.createElement('style');style.id='np-checkout-layout';
  style.textContent=`.modal-bg:has(.np-receipt-checkout){padding:12px!important;align-items:center!important;overflow:hidden!important}
.modal-bg .modal-card.np-receipt-checkout{display:flex!important;flex-direction:column!important;box-sizing:border-box!important;max-height:calc(100vh - 24px)!important;max-height:calc(100dvh - 24px)!important;overflow:hidden!important;padding:0!important;min-height:0!important}
.np-checkout-details{min-height:0;overflow-y:auto;overflow-x:hidden;scrollbar-gutter:stable;padding:28px 24px 18px;overscroll-behavior:contain}
.np-checkout-receipt{flex:none;padding:14px 24px 18px;border-top:1px solid #d4af5540;background:#10100d}
.np-checkout-receipt .field-label{margin-top:0!important}
.np-checkout-receipt input[type=file]{display:block!important;box-sizing:border-box;width:100%!important;max-width:100%;min-height:44px;color:#fff}
.np-checkout-receipt button{position:static!important;width:100%;margin-top:10px}
@media(max-width:600px){.np-checkout-details{padding:24px 16px 14px}.np-checkout-receipt{padding:12px 16px 14px}}`;
  document.head.append(style);
 }
 const label=input.previousElementSibling,footer=document.createElement('div'),details=document.createElement('div');
 footer.className='np-checkout-receipt';details.className='np-checkout-details';
 if(label?.classList.contains('field-label'))footer.append(label);
 footer.append(input,button);
 while(modal.firstChild)details.append(modal.firstChild);
 modal.classList.add('np-receipt-checkout');modal.append(details,footer);
}
function receivingAccounts(){
 const modal=document.getElementById('pur-cycles')?.closest('.modal-card');
 if(!modal||typeof SESSION==='undefined')return;
 const banks=(SESSION.paymentAccounts||[]).filter(b=>String(b.status||'active').toLowerCase()==='active'&&b.account_name&&b.account_number);
 if(!banks.length)return;
 const block=Array.from(modal.querySelectorAll('div')).find(el=>el.dataset.receivingAccounts!==undefined||el.firstElementChild?.textContent.trim()==='PAY TO');
 if(!block)return;
 const title=document.createElement('div');title.textContent='PAY TO — CHOOSE A RECEIVING ACCOUNT';title.style.cssText='color:var(--gold);font-weight:700;margin-bottom:8px';
 block.replaceChildren(title);block.dataset.receivingAccounts='';
 for(const bank of banks){
  const item=document.createElement('div'),name=document.createElement('div'),number=document.createElement('div');
  item.style.cssText='padding:8px 0;overflow-wrap:anywhere';
  name.textContent=bank.bank_name+' · '+bank.account_name;
  number.textContent=bank.account_number;number.className='mono';number.style.cssText='font-size:16px;color:var(--gold);font-weight:900';
  item.append(name,number);block.append(item);
 }
}
window.npBuyerLoad=async function(planId,token){
 checkoutLayout();
 const state=NP_BUYER_CHECKOUT,element=state?.element;
 const current=()=>token===NP_BUYER_CHECKOUT_SEQ&&state===NP_BUYER_CHECKOUT&&element&&element===document.getElementById('pur-cycles');
 try{
  const result=await safeFetchJson(API+'/plan_purchase_options?plan_id='+encodeURIComponent(planId),{},15000,false);
  if(!current())return;
  if(!result?.success||!result.data||String(result.data.id)!==String(planId))throw Error(result?.error||'Current package terms could not be verified');
  npBuyerRender(result.data);
  receivingAccounts();
  const p=result.data,w=p.withdrawal_rules,parts=[];
  if(p.managed_progress){
   parts.push('Continuing eligible payouts included',Number(p.payout_split)+'% trader share');
   if(w&&typeof w.profit_cap_enabled==='boolean')parts.push(w.profit_cap_enabled?Number(w.profit_cap)+'% gross profit cap per cycle':'No gross profit cap');
   const paid=Object.values(p.reset_stage_prices||{}).some(v=>Number(v)>0)||Number(p.reset_fee)>0||Number(p.funded_reset_fee)>0;
   parts.push(paid?'Paid resets available':'No resets');
  }
  const status=document.getElementById('pur-price-status');if(status)status.textContent=parts.join(' · ');
 }catch(error){
  if(!current())return;
  state.ready=false;
  for(const id of ['pur-file','pur-submit']){const el=document.getElementById(id);if(el)el.disabled=true;}
  const status=document.getElementById('pur-price-status');if(status)status.textContent=(error.message||'Current package terms are unavailable')+'. Close checkout and reopen to retry. If already paid, do not pay again.';
 }
};
})();
