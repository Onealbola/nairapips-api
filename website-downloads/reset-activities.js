/* Compact dashboard entry point; original reset eligibility/payment actions stay intact. */
(function(){
'use strict';
if(window.NP_RESET_ACTIVITIES_RELEASE||typeof npRenderPreviousResetPanel!=='function')return;
window.NP_RESET_ACTIVITIES_RELEASE='reset-activities-20261209-v3';
let owner='',expanded=false,syncOwner='',syncMessage='',loading=false;
function identity(){return currentOwner()+'|'+String(SESSION.auth_token||SESSION.token||'')}
function syncText(){if(syncOwner!==identity()){syncOwner=identity();syncMessage='';}return syncMessage||'Check your available resets and payment updates.'}
function toolbar(){const line=document.createElement('div');line.style.cssText='display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin:10px 0';const button=document.createElement('button');button.type='button';button.className='btn btn-gold';button.dataset.resetActivitiesRefresh='';button.textContent='Refresh resets';button.disabled=loading;const text=document.createElement('span');text.dataset.resetActivitiesSync='';text.textContent=syncText();line.append(button,text);return line;}
function currentOwner(){return String(SESSION.data?.trader?.id||SESSION.trader?.id||'')}
const style=document.createElement('style');style.textContent=`
.np-reset-activities{border:1px solid #d4af3745;border-radius:16px;background:linear-gradient(135deg,#b18c2010,#101010);margin-bottom:18px;min-width:0;overflow:hidden}
.np-reset-activities>summary{display:flex;align-items:center;justify-content:space-between;gap:12px;list-style:none;cursor:pointer;padding:18px 20px;min-height:76px;box-sizing:border-box}
.np-reset-activities>summary::-webkit-details-marker{display:none}.np-reset-activities>summary:focus-visible{outline:2px solid #ffda5c;outline-offset:-4px;border-radius:15px}
.np-reset-activities-title{display:block;font-size:16px;font-weight:850;color:#fff}.np-reset-activities-sub{display:block;font-size:12px;color:#a6a6a6;margin-top:4px}
.np-reset-activities-meta{display:flex;gap:12px;align-items:center;flex-shrink:0}.np-reset-activities-count{border:1px solid #d4af3750;border-radius:20px;padding:5px 10px;color:#ffda5c;font-size:11px;font-weight:800;white-space:nowrap}
.np-reset-activities-arrow{color:#ffda5c;display:block;transition:transform .15s}.np-reset-activities[open]>summary .np-reset-activities-arrow{transform:rotate(180deg)}
.np-reset-activities-content{padding:0 20px 18px;min-width:0}.np-reset-activities-content .mono{overflow-wrap:anywhere}
@media(max-width:480px){.np-reset-activities>summary{padding:15px}.np-reset-activities-content{padding:0 14px 15px}.np-reset-activities-title{font-size:15px}.np-reset-activities-sub{font-size:11px}.np-reset-activities-meta{gap:8px}.np-reset-activities-content button{max-width:100%;white-space:normal}}
`;document.head.appendChild(style);
function compact(panel){
 const head=panel?.querySelector('.np-smart-panel-head');
 if(!head||!/PREVIOUS\s*\/\s*BREACHED ACCOUNTS.*RESET/i.test(head.textContent))return null;
 const count=Number.parseInt(head.querySelector('.pill')?.textContent||'',10);
 if(!Number.isFinite(count))return null;
 const nextOwner=currentOwner();if(owner!==nextOwner){owner=nextOwner;expanded=false}
 head.remove();
 for(const span of panel.querySelectorAll('span'))if(/Authority:/.test(span.textContent))span.remove();
 const details=document.createElement('details');details.className='np-reset-activities';details.dataset.resetActivities='';details.open=expanded;
 details.innerHTML='<summary aria-label="Activities: view resets"><span><span class="np-reset-activities-title">Activities</span><span class="np-reset-activities-sub">View your resets and payment updates</span></span><span class="np-reset-activities-meta"><span class="np-reset-activities-count">'+(count?count+' reset'+(count===1?'':'s'):'Check resets')+'</span><span class="np-reset-activities-arrow" aria-hidden="true">⌄</span></span></summary><div class="np-reset-activities-content"></div>';
 if(!panel.querySelector('[data-reset-activities-refresh]'))details.lastElementChild.append(toolbar());
 details.lastElementChild.append(...Array.from(panel.childNodes));
 return details;
}
const render=npRenderPreviousResetPanel;
window.npRenderPreviousResetPanel=function(...args){
 let html=render.apply(this,args);if(!html)html='<section><div class="np-smart-panel-head"><b>PREVIOUS / BREACHED ACCOUNTS · RESET & PAYMENT</b><span class="pill">0 ACTIONS</span></div></section>';
 const template=document.createElement('template');template.innerHTML=html;
 const panel=template.content.querySelector('section'),details=compact(panel);
 return details?details.outerHTML:html;
};
// Some dashboards paint before this hosted bundle arrives. Compact those
// existing panels too, including later partial/legacy dashboard updates.
let frame=0;
function enhance(){frame=0;for(const head of document.querySelectorAll('.np-smart-panel-head')){
 const panel=head.closest('section');if(!panel||panel.closest('[data-reset-activities]'))continue;
 const details=compact(panel);if(details)panel.replaceWith(details);
}}
function schedule(){if(!frame)frame=requestAnimationFrame(enhance)}
function boot(){enhance();new MutationObserver(schedule).observe(document.body,{childList:true,subtree:true});}
if(document.body)boot();else document.addEventListener('DOMContentLoaded',boot,{once:true});
document.addEventListener('click',async event=>{
 const button=event.target.closest?.('[data-reset-activities-refresh]');if(!button||loading)return;
 const who=identity(),tid=currentOwner();if(!tid)return;loading=true;syncOwner=who;syncMessage='Checking reset eligibility…';
 document.querySelectorAll('[data-reset-activities-refresh]').forEach(b=>b.disabled=true);document.querySelectorAll('[data-reset-activities-sync]').forEach(n=>n.textContent=syncMessage);
 try{
  const response=await safeFetchJson(API+'/trader_previous_reset_actions?trader_id='+encodeURIComponent(tid)+'&_t='+Date.now(),{cache:'no-store'},20000,false);
  if(identity()!==who)return;
  const rows=response?.actions||response?.data?.actions,diagnostics=response?.diagnostics||response?.data?.diagnostics||[];
  if(response?.success===false||!Array.isArray(rows)||diagnostics.some(d=>d.error||d.status==='error'))throw Error('The complete reset list could not be verified. Please retry.');
  SESSION.previousResetActions=rows;syncMessage=rows.length?'Reset eligibility updated.':'No reset or payment actions were returned for your accounts.';
  if(typeof renderApp==='function'&&SESSION.currentTab==='dashboard')renderApp();
 }catch(error){if(identity()===who)syncMessage='Reset records could not be refreshed. Please try again; existing records are retained.';}
 finally{loading=false;if(identity()===who){document.querySelectorAll('[data-reset-activities-refresh]').forEach(b=>b.disabled=false);document.querySelectorAll('[data-reset-activities-sync]').forEach(n=>n.textContent=syncMessage);}}
});
document.addEventListener('toggle',event=>{const panel=event.target;if(panel.matches?.('[data-reset-activities]')&&panel.isConnected){owner=currentOwner();expanded=panel.open}},true);
})();
