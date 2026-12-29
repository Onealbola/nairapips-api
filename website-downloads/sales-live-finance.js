/* Distinguish cash paid by payment date from outcomes of selected purchase dates. */
(function(){
'use strict';
if(typeof npSalesScopedReportV224!=='function'||window.NP_SALES_FINANCE_RELEASE)return;
window.NP_SALES_FINANCE_RELEASE='2026-12-29-reset-inclusive-sales';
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
 latest={revenue:response.sales_revenue,cash:response.cash_flow,error,stamp:response.generated_at,identity:key()};return report;
};
function fillDetails(section,scope,scroll=false){
 const group=latest.cash[scope],details=section.querySelector('[data-cash-details]');opened=scope;
 section.querySelectorAll('[data-cash-scope]').forEach(button=>button.setAttribute('aria-expanded',String(button.dataset.cashScope===scope)));
 details.hidden=false;details.innerHTML='<div style="display:flex;justify-content:space-between;align-items:center;gap:12px"><h3 tabindex="-1">'+(scope==='today'?'Payments made today':'Payments in selected dates')+' · '+group.paid_payout_count+'</h3><button class="btn btn-ghost" data-cash-close>Close list</button></div><p>Paid records by payment date · all purchase dates · Africa/Lagos.</p><div style="max-width:100%;overflow:auto"><table><thead><tr><th>Trader</th><th>MT5</th><th>Paid date / time</th><th>Amount paid</th><th>Payment reference</th></tr></thead><tbody>'+group.records.map(row=>'<tr><td>'+esc(row.trader_name||'Trader '+row.trader_id.slice(0,8))+'</td><td>'+esc(row.mt5_login||'—')+'</td><td>'+esc(row.paid_at?new Date(row.paid_at).toLocaleString('en-GB',{timeZone:'Africa/Lagos'}):'Payment date unavailable')+'</td><td>'+esc(money(row.amount))+'</td><td>'+esc(row.id)+'</td></tr>').join('')+(group.records.length?'':'<tr><td colspan="5">No recorded paid payouts in this period.</td></tr>')+'</tbody></table></div>';
 details.querySelector('[data-cash-close]').onclick=()=>{details.hidden=true;opened=null;section.querySelectorAll('[data-cash-scope]').forEach(button=>button.setAttribute('aria-expanded','false'))};
 if(scroll){details.querySelector('h3').focus({preventScroll:true});details.scrollIntoView({behavior:'smooth',block:'nearest'})}
}
function dateShortcuts(){
 const from=document.getElementById('np-sales-from'),to=document.getElementById('np-sales-to');
 if(!from||!to||document.getElementById('np-sales-date-shortcuts'))return;
 const bar=document.createElement('div');bar.id='np-sales-date-shortcuts';bar.setAttribute('aria-label','Quick report periods');bar.style.cssText='display:flex;flex-wrap:wrap;gap:8px;margin-bottom:16px';
 bar.innerHTML=['Today','Yesterday','This Week','This Month'].map((label,i)=>'<button type="button" class="btn btn-ghost" data-sales-period="'+i+'" style="color:#f8fafc;border:1px solid #655526">'+label+'</button>').join('');
 const controls=from.closest('label')?.parentElement||from.parentElement;controls.parentElement.insertBefore(bar,controls);
 bar.onclick=event=>{
  const button=event.target.closest('[data-sales-period]');if(!button)return;
  const parts=new Intl.DateTimeFormat('en-GB',{timeZone:'Africa/Lagos',year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(new Date());
  const part=name=>parts.find(p=>p.type===name).value;
  const end=new Date(Date.UTC(Number(part('year')),Number(part('month'))-1,Number(part('day')))),start=new Date(end);
  if(button.dataset.salesPeriod==='1'){end.setUTCDate(end.getUTCDate()-1);start.setTime(end.getTime());}
  if(button.dataset.salesPeriod==='2')start.setUTCDate(start.getUTCDate()-((start.getUTCDay()+6)%7));
  if(button.dataset.salesPeriod==='3')start.setUTCDate(1);
  const input=date=>String(date.getUTCDate()).padStart(2,'0')+'/'+String(date.getUTCMonth()+1).padStart(2,'0')+'/'+date.getUTCFullYear();
  from.value=input(start);to.value=input(end);
  if(typeof npSalesDatesChanged==='function')npSalesDatesChanged();
  loadSalesOutcomes();
 };
}
function renderRevenue(box){
 const data=latest.revenue;if(!data)return;
 const old=box.querySelector('#np-sales-revenue');if(old?.dataset.stamp===latest.stamp)return;
 const section=document.createElement('section');section.id='np-sales-revenue';section.dataset.stamp=latest.stamp;section.className='card mb-4';
 const amount=g=>g.amount==null?'Unavailable':money(g.amount);
 const labels={new_purchases:'NEW PURCHASES',resets:'PAID RESETS',total:'TOTAL SALES'};
 section.innerHTML='<h2 style="font-size:21px;color:#f8fafc">Sales revenue · purchases and resets</h2><p style="color:#cbd5e1">Approved recorded fees in the selected dates. Reset payments count towards revenue, not new account outcomes.</p><div class="grid md:grid-cols-3 gap-3">'+Object.entries(labels).map(([scope,label])=>'<button type="button" class="card" data-revenue-scope="'+scope+'" style="text-align:left;color:#f8fafc"><b>'+label+'</b><strong style="display:block;font-size:28px;color:#ffda5c">'+esc(amount(data[scope]))+'</strong><span>'+data[scope].count+' transactions</span><div>View matching payments →</div></button>').join('')+'</div><div data-revenue-details hidden></div>';
 const show=scope=>{
  const details=section.querySelector('[data-revenue-details]');details.hidden=false;
  details.innerHTML='<h3 style="margin-top:16px">'+labels[scope]+' · '+data[scope].count+' transactions</h3><div style="overflow:auto"><table><thead><tr><th>Trader</th><th>Type</th><th>Plan</th><th>Sale date</th><th>Recorded fee</th><th>Reference</th></tr></thead><tbody>'+data[scope].records.map(r=>'<tr><td>'+esc(r.trader_name||r.trader_id)+'</td><td>'+esc(r.kind==='reset'?'Reset':'New purchase')+'</td><td>'+esc(r.plan)+'</td><td>'+esc(r.sale_date)+'</td><td>'+esc(r.amount==null?'Unavailable':money(r.amount))+'</td><td>'+esc(r.id)+'</td></tr>').join('')+'</tbody></table></div>';
 };
 section.querySelectorAll('[data-revenue-scope]').forEach(button=>button.onclick=()=>show(button.dataset.revenueScope));
 old?.remove();box.prepend(section);
 const card=box.querySelector('[data-sales-metric="sales_amount"],[data-revenue-summary]');
 if(card){
  card.removeAttribute('data-sales-metric');card.dataset.revenueSummary='total';
  const parts=card.children;if(parts[0])parts[0].textContent='TOTAL SALES';if(parts[1])parts[1].textContent=amount(data.total);if(parts[2])parts[2].textContent=data.total.count+' transactions · new purchases + paid resets';if(parts[3])parts[3].textContent='View matching transactions →';
  card.onclick=event=>{event.stopPropagation();show('total');section.scrollIntoView({behavior:'smooth',block:'start'})};
 }
}
function render(){
 frame=0;dateShortcuts();const box=document.getElementById('np-sales-result');if(!box||!box.querySelector('[data-sales-metric]'))return;
 if(!latest||latest.identity!==key()){box.querySelector('#np-sales-cash-flow')?.remove();return}
 if(box.dataset.completeAt!==latest.stamp)return;
 const clarify=(metric,label,note)=>{const button=box.querySelector('[data-sales-metric="'+metric+'"]');if(!button)return;const parts=button.children;if(parts[0]&&parts[0].textContent!==label)parts[0].textContent=label;if(parts[2]&&parts[2].textContent!==note)parts[2].textContent=note};
 renderRevenue(box);
 // One payout total only: actual payments within the selected payment dates.
 box.querySelector('[data-sales-metric="payout_amount"]')?.remove();
 clarify('collected_payout','PURCHASES THAT RECEIVED PAYOUT','Selected purchases with at least one paid payout');
 const signature=latest.stamp,old=box.querySelector('#np-sales-cash-flow');if(old?.dataset.signature===signature)return;
 const section=document.createElement('section');section.id='np-sales-cash-flow';section.className='card mb-4';section.dataset.signature=signature;
 if(latest.error){section.setAttribute('role','status');section.textContent=latest.error;old?.remove();box.prepend(section);return}
 const dateLabel=value=>{if(!value)return '';const [y,m,d]=value.split('-');return d+'/'+m+'/'+y};
 const c=latest.cash,periodLabel=c.period.from||c.period.to?(dateLabel(c.period.from)||'Beginning')+' – '+(dateLabel(c.period.to)||'Today'):'All time',card=(scope,title,group,note)=>'<button type="button" class="card" data-cash-scope="'+scope+'" aria-controls="np-sales-cash-details" aria-expanded="false" style="width:100%;text-align:left;cursor:pointer;color:#f8fafc"><div style="color:#e5e7eb;font-weight:800">'+title+'</div><strong style="display:block;font-size:30px;color:#4ade80;margin:8px 0">'+esc(money(group.payout_amount))+'</strong><div style="color:#cbd5e1">'+group.paid_payout_count+' paid payment'+(group.paid_payout_count===1?'':'s')+' · '+note+'</div><small style="color:#ffda5c">View matching payments →</small></button>';
 section.style.color='#f8fafc';
 section.innerHTML='<h2 style="font-size:21px;font-weight:800;color:#f8fafc">Payout report</h2><p style="color:#cbd5e1">Total paid: '+esc(periodLabel)+'. Includes every completed payout in these dates, regardless of when the account was purchased.</p><div class="grid md:grid-cols-2 gap-3" style="margin:14px 0">'+card('period','TOTAL PAYOUT · '+esc(periodLabel),c.period,'Completed payments in the report period')+card('today','PAID TODAY · '+esc(dateLabel(c.today.day)),c.today,'Nigerian business day')+'</div>'+(c.undated_paid_records?'<p>'+c.undated_paid_records+' paid records have no valid payment date and cannot be assigned to a day.</p>':'')+'<div id="np-sales-cash-details" data-cash-details hidden aria-live="polite"></div>';
 box.querySelector('[data-cash-summary]')?.remove();
 const salesCard=box.querySelector('[data-sales-metric="sales_amount"],[data-revenue-summary]');
 if(salesCard){salesCard.insertAdjacentHTML('afterend',card('period','TOTAL PAYOUT',c.period,esc(periodLabel)+' · all purchases').replace('data-cash-scope="period"','data-cash-summary="period"'));salesCard.nextElementSibling.onclick=()=>fillDetails(section,'period',true);}
 old?.remove();box.prepend(section);section.insertAdjacentHTML('afterend','<h2 data-purchase-outcomes-title style="font-size:21px;color:#f8fafc;margin:20px 0 12px">Account outcomes · purchases sold in the selected dates</h2>');box.querySelectorAll('[data-purchase-outcomes-title]').forEach((title,i)=>{if(i)title.remove()});section.querySelectorAll('[data-cash-scope]').forEach(button=>button.onclick=()=>fillDetails(section,button.dataset.cashScope,true));if(opened)fillDetails(section,opened);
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
