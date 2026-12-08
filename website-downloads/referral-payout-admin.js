/* Keep the existing Affiliates payout table current without rebuilding its forms. */
(function(){
'use strict';
if(window.NP_REFERRAL_PAYOUT_ADMIN)return;
window.NP_REFERRAL_PAYOUT_ADMIN='2026-12-08';
let busy=false,lastConfirmed=null,frame=0,activeToken=null;
const seen=new WeakSet();
const esc=value=>String(value==null?'':value).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function session(){return typeof SESSION==='object'?SESSION:null}
function card(){return document.querySelector('[data-np-referral-payouts]')}
function money(value){if(value==null||value==='')return '—';const n=Number(value);return Number.isFinite(n)?new Intl.NumberFormat('en-NG',{style:'currency',currency:'NGN'}).format(n):'—'}
function render(rows){
 const pane=card();if(!pane)return;
 const body=pane.querySelector('tbody');if(!body)return;
 body.innerHTML=rows.map(p=>{
  const state=String(p.status||'pending').toLowerCase();
  const actions=['pending','approved','processing'].includes(state)?[['approved','Approve'],['paid','Mark Paid'],['rejected','Reject']].filter(([s])=>s!==state):[];
  const date=p.created_at?new Date(p.created_at).toLocaleString('en-GB',{timeZone:'Africa/Lagos'}):'';
  return '<tr><td>'+esc(p.partner_code||'—')+'<br><small>'+esc(p.source==='trader_referral'?'Trader referral':'Affiliate')+'</small></td><td>'+esc(p.partner_name||'—')+'<br><small>'+esc(date?date+' WAT':'')+'</small></td><td>'+esc(p.partner_email||'')+'<br>'+esc(p.partner_phone||'')+'</td><td>'+esc(money(p.amount))+'</td><td>'+esc(p.payment_method||'Bank Transfer')+'</td><td>'+esc(p.bank_name||'')+'<br>'+esc(p.account_number||'')+' '+esc(p.account_name||'')+'</td><td>'+esc(state)+'</td><td>'+actions.map(([status,label])=>'<button class="btn btn-sm '+(status==='paid'?'btn-green':status==='rejected'?'btn-red':'btn-gold')+'" data-referral-request="'+esc(p.id)+'" data-referral-status="'+status+'">'+label+'</button>').join(' ')+'</td></tr>';
 }).join('')||'<tr><td colspan="8">No withdrawal requests in this list.</td></tr>';
}
async function refresh(){
 const pane=card(),s=session();if(!pane||!s||!s.token||busy||document.hidden||typeof api!=='function')return;
 const token=s.token;if(activeToken!==token){activeToken=token;lastConfirmed=null;const body=pane.querySelector('tbody');if(body)body.innerHTML='<tr><td colspan="8">Checking withdrawal requests…</td></tr>';}busy=true;
 try{
  const result=await api('/affiliate_payout_requests?limit=1000');
  if(!session()||session().token!==token)return;
  const rows=result&&result.data&&result.data.requests||result&&result.requests;
  if(!Array.isArray(rows))throw Error('The complete withdrawal list was not returned.');
  s.affiliatePayoutRequests=rows;lastConfirmed=new Date();
  render(rows);
  const current=card();if(current){const status=current.querySelector('[data-referral-sync]');if(status){status.textContent='Updated '+lastConfirmed.toLocaleTimeString('en-GB')+' · refreshes every 30 seconds';status.style.color='';}}
 }catch(error){
  if(!session()||session().token!==token)return;
  const current=card();if(current){
   const status=current.querySelector('[data-referral-sync]');if(status){status.textContent='Could not refresh withdrawal requests. '+(lastConfirmed?'Last confirmed records remain visible.':'Use Refresh requests to retry.');status.style.color='#ff9999';}
   if(!lastConfirmed){const body=current.querySelector('tbody');if(body)body.innerHTML='<tr><td colspan="8">Withdrawal requests are temporarily unavailable.</td></tr>';}
  }
 }finally{busy=false;}
}
function enhance(){
 frame=0;
 for(const heading of document.querySelectorAll('#content h3')){
  if(!/^(Affiliate Payout Requests|Affiliate & Referral Payout Requests)$/.test(heading.textContent.trim()))continue;
  const pane=heading.closest('.card');if(!pane||seen.has(pane))continue;
  seen.add(pane);pane.setAttribute('data-np-referral-payouts','');heading.textContent='Affiliate & Referral Payout Requests';
  const line=document.createElement('div');line.style.cssText='display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin:10px 0';
  const button=document.createElement('button');button.type='button';button.className='btn btn-sm btn-gold';button.textContent='Refresh requests';button.addEventListener('click',refresh);
  const status=document.createElement('span');status.setAttribute('data-referral-sync','');status.textContent='Checking withdrawal requests…';line.append(button,status);heading.after(line);
  pane.addEventListener('click',event=>{const action=event.target.closest('[data-referral-request]');if(action&&typeof window.updateAffiliatePayoutRequest==='function')window.updateAffiliatePayoutRequest(action.dataset.referralRequest,action.dataset.referralStatus);});
  refresh();
 }
}
function schedule(){if(!frame)frame=requestAnimationFrame(enhance)}
function boot(){new MutationObserver(schedule).observe(document.body,{childList:true,subtree:true});enhance();setInterval(refresh,30000);document.addEventListener('visibilitychange',()=>{if(!document.hidden)refresh()});}
if(document.body)boot();else document.addEventListener('DOMContentLoaded',boot,{once:true});
})();
