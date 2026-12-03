/* Distinguish cash paid by payment date from outcomes of selected purchase dates. */
(function(){
'use strict';
if(typeof npSalesScopedReportV224!=='function'||window.NP_SALES_FINANCE_RELEASE)return;
window.NP_SALES_FINANCE_RELEASE='2026-12-03';
const key=()=>typeof SESSION==='undefined'?'':String(SESSION.token||'')+'|'+String(SESSION.admin?.id||'');
const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let latest=null,frame=0,opened=null;
function verify(group){
 if(!group||!Array.isArray(group.records)||!Number.isFinite(group.payout_amount)||group.payout_amount<0||group.paid_payout_count!==group.records.length)throw Error('Cash payout totals could not be verified. Refresh the report.');
 const seen=new Set();let sum=0;
 for(const row of group.records){if(!row.id||seen.has(row.id)||!Number.isFinite(row.amount)||row.amount<0)throw Error('A cash payout record could not be verified.');seen.add(row.id);sum+=Math.round(row.amount*100)}
 if(!Number.isSafeInteger(sum)||sum!==Math.round(group.payout_amount*100))throw Error('Cash payout records do not match their total.');
}
const original=npSalesScopedReportV224;
window.npSalesScopedReportV224=function(response,...args){
 const report=original.call(this,response,...args);let error='';
 try{if(!response.cash_flow)throw Error('Cash payout totals are unavailable. Refresh after the update.');for(const part of ['today','period','all_time'])verify(response.cash_flow[part]);if(response.cash_flow.period.from!==response.from||response.cash_flow.period.to!==response.to)throw Error('Cash payout date range could not be verified.')}catch(e){error=e.message}
 latest={cash:response.cash_flow,error,stamp:response.generated_at,identity:key()};return report;
};
function fillDetails(section,scope,scroll=false){
 const group=latest.cash[scope],details=section.querySelector('[data-cash-details]');opened=scope;
 section.querySelectorAll('[data-cash-scope]').forEach(button=>button.setAttribute('aria-expanded',String(button.dataset.cashScope===scope)));
 details.hidden=false;details.innerHTML='<div style="display:flex;justify-content:space-between;align-items:center;gap:12px"><h3 tabindex="-1">'+(scope==='today'?'Payments made today':'Payments in selected dates')+' · '+group.paid_payout_count+'</h3><button class="btn btn-ghost" data-cash-close>Close list</button></div><p>Paid records by payment date · all purchase dates · Africa/Lagos.</p><div style="max-width:100%;overflow:auto"><table><thead><tr><th>Trader</th><th>MT5</th><th>Paid date / time</th><th>Amount paid</th><th>Payment reference</th></tr></thead><tbody>'+group.records.map(row=>'<tr><td>'+esc(row.trader_name||'Trader '+row.trader_id.slice(0,8))+'</td><td>'+esc(row.mt5_login||'—')+'</td><td>'+esc(row.paid_at?new Date(row.paid_at).toLocaleString('en-GB',{timeZone:'Africa/Lagos'}):'Payment date unavailable')+'</td><td>'+esc(money(row.amount))+'</td><td>'+esc(row.id)+'</td></tr>').join('')+(group.records.length?'':'<tr><td colspan="5">No recorded paid payouts in this period.</td></tr>')+'</tbody></table></div>';
 details.querySelector('[data-cash-close]').onclick=()=>{details.hidden=true;opened=null;section.querySelectorAll('[data-cash-scope]').forEach(button=>button.setAttribute('aria-expanded','false'))};
 if(scroll){details.querySelector('h3').focus({preventScroll:true});details.scrollIntoView({behavior:'smooth',block:'nearest'})}
}
function render(){
 frame=0;const box=document.getElementById('np-sales-result');if(!box||!box.querySelector('[data-sales-metric]'))return;
 if(!latest||latest.identity!==key()){box.querySelector('#np-sales-cash-flow')?.remove();return}
 if(box.dataset.completeAt!==latest.stamp)return;
 const clarify=(metric,label,note)=>{const button=box.querySelector('[data-sales-metric="'+metric+'"]');if(!button)return;const parts=button.children;if(parts[0]&&parts[0].textContent!==label)parts[0].textContent=label;if(parts[2]&&parts[2].textContent!==note)parts[2].textContent=note};
 clarify('payout_amount','LIFETIME PAYOUT · SELECTED PURCHASES','All payment dates · purchases in the sold-date filter');
 clarify('collected_payout','PURCHASES THAT RECEIVED PAYOUT','Selected purchases with at least one paid payout');
 const signature=latest.stamp,old=box.querySelector('#np-sales-cash-flow');if(old?.dataset.signature===signature)return;
 const section=document.createElement('section');section.id='np-sales-cash-flow';section.className='card mb-4';section.dataset.signature=signature;
 if(latest.error){section.setAttribute('role','status');section.textContent=latest.error;old?.remove();box.prepend(section);return}
 const c=latest.cash,card=(scope,title,group,note)=>'<button type="button" class="card" data-cash-scope="'+scope+'" aria-controls="np-sales-cash-details" aria-expanded="false" style="width:100%;text-align:left;cursor:pointer"><div>'+title+'</div><strong style="display:block;font-size:30px;color:#4ade80;margin:8px 0">'+esc(money(group.payout_amount))+'</strong><div>'+group.paid_payout_count+' paid payment'+(group.paid_payout_count===1?'':'s')+' · '+note+'</div><small style="color:#ffda5c">View matching payments →</small></button>';
 section.innerHTML='<h2 style="font-size:21px;font-weight:800">Cash payouts · payment dates</h2><p>These figures include all purchases. The purchase-outcome cards below follow your selected sold dates.</p><div class="grid md:grid-cols-2 gap-3" style="margin:14px 0">'+card('today','PAID TODAY · '+esc(c.today.day),c.today,'Nigerian business day')+card('period',c.period.from||c.period.to?'PAID IN SELECTED DATES':'ALL-TIME PAID · ALL PURCHASES',c.period,'Payment date · all purchases')+'</div>'+(c.undated_paid_records?'<p>'+c.undated_paid_records+' paid records have no valid payment date and cannot be assigned to a day.</p>':'')+'<div id="np-sales-cash-details" data-cash-details hidden aria-live="polite"></div>';
 old?.remove();box.prepend(section);section.querySelectorAll('[data-cash-scope]').forEach(button=>button.onclick=()=>fillDetails(section,button.dataset.cashScope,true));if(opened)fillDetails(section,opened);
}
function schedule(){if(!frame)frame=requestAnimationFrame(render)}
function refresh(){if(typeof SESSION!=='undefined'&&SESSION.currentMod==='salesOutcomes'&&!document.hidden)loadSalesOutcomes(true)}
document.addEventListener('visibilitychange',()=>{if(!document.hidden)refresh()});
// Existing financial writes remain authoritative; only confirmed responses trigger a read.
if(typeof api==='function'){
 const core=api;window.api=function(path,method='GET',...args){const result=core.call(this,path,method,...args);if(method!=='GET'&&/payout/i.test(String(path)))return Promise.resolve(result).then(value=>{if(value?.success!==false)refresh();return value});return result};
}
function boot(){new MutationObserver(schedule).observe(document.body,{childList:true,subtree:true});render()}
if(document.body)boot();else document.addEventListener('DOMContentLoaded',boot,{once:true});
})();
