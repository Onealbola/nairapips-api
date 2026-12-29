/* Published conduct policy; presentation only, never a trading/account mutation. */
(function(){
'use strict';
if(window.NP_POLICY_RULES_RELEASE||typeof renderProfile!=='function')return;
window.NP_POLICY_RULES_RELEASE='NP-MANUAL-2026-12-29-v4';
const profileCore=renderProfile,mainCore=renderMain,sidebarCore=renderSidebar,navigate=setTab;
const style=document.createElement('style');
style.textContent='.sidebar .np-policy-nav{border:1px solid #d4af37!important;border-left:4px solid #ffdc72!important;background:#d4af3715!important;color:#ffe18a!important;font-weight:850!important;white-space:normal!important;line-height:1.4!important;margin:8px 0 14px!important}.np-policy-acceptance{padding:14px 16px;border:1px solid #d4af37;border-radius:12px;background:#d4af3710;margin:14px 0 20px}.np-policy-acceptance strong{display:block;color:#ffdc72;margin-bottom:5px}.np-policy{max-width:1000px;min-width:0;color:#eee;line-height:1.7;overflow-wrap:anywhere}.np-policy h2{font-size:23px;line-height:1.3;color:#ffdc72;margin:8px 0 14px}.np-policy h3{font-size:17px;line-height:1.4;margin:22px 0 7px;color:#fff}.np-policy p{margin:8px 0 12px}.np-policy ul{padding-left:22px;list-style:disc}.np-policy-version{font-size:12px;color:#c9c4b5}.np-policy-lead{border-left:3px solid #ffdc72;padding:12px 16px;background:#ffdc720b;font-weight:750}.module-policyRules{min-width:0}.module-policyRules>.card{max-width:1000px}.np-policy-foot{border-top:1px solid #ffffff24;padding-top:15px;margin-top:24px;font-size:13px;color:#c9c4b5}@media(max-width:600px){.np-policy h2{font-size:21px}.np-policy{font-size:14px}.module-policyRules .card{padding:16px!important}}';
document.head.append(style);
function policy(){return `<section class="np-policy" aria-labelledby="np-manual-policy-title" data-policy-version="NP-MANUAL-2026-12-29-v4">
<p class="np-policy-version">Version NP-MANUAL-2026-12-29-v4 · Published 29 December 2026 · Plain-English wording</p>
<div class="np-policy-acceptance" role="note"><strong>Buying an account means you accept the rules</strong>By purchasing a NairaPips account, you accept the Terms and Conditions and Policy &amp; Trading Rules that apply to that purchase. Read them before you pay.</div>
<h2 id="np-manual-policy-title">Trade by Hand. No Trading Bots or Coordinated Trading.</h2>
<p class="np-policy-lead">Make your own trading decisions. Place and manage your trades yourself. Do not use software or coordinated trading to rush through our challenges.</p>
<h3>1. No software that trades for you</h3>
<p>Do not use bots, expert advisers (EAs), trade copiers, scripts, macros, AI trading tools or services that trade for you. Do not use any tool or arrangement that opens, manages or closes trades automatically, or links trades across accounts.</p>
<p>This rule covers free and paid tools, public and private tools, and tools with any name.</p>
<h3>2. Do not copy, coordinate or split trades to beat the system</h3>
<p>Do not use copied trades, linked accounts or people working together to speed up your profit target, pass a phase or get a funded account.</p>
<p>Do not stack positions or split one planned large trade into many small trades to hide a banned method or get around your account’s risk limits. Groups of trades opened or closed close together may be part of this behaviour.</p>
<p>Closing trades by hand does not make them acceptable if they were opened using a banned method.</p>
<h3>3. Waiting a few seconds does not make it allowed</h3>
<p>Do not delay, spread out, split or change your orders to hide a banned method or avoid our checks. No waiting time between trades makes a banned method allowed. Opening or closing trades a little further apart does not remove the rule.</p>
<h3>4. We look at the full trading pattern</h3>
<p>We may check:</p>
<ul><li>The order and timing of your trades.</li><li>Repeated lot sizes and the total size of your open trades.</li><li>Trades using the same price levels.</li><li>The same behaviour repeated in Phase 1, Phase 2 or funded trading.</li><li>Connections and matching trades between accounts.</li></ul>
<p>Timing alone does not prove that you broke a rule. We look at the full evidence.</p>
<h3>5. Normal stop-loss and take-profit orders are allowed</h3>
<p>You may manually set pending orders, stop-loss and take-profit levels, as long as you follow your account’s other rules. Trades closing together at these levels do not, by themselves, prove banned software use.</p>
<p>NairaPips may still use its own risk controls and staff actions to protect accounts. These are different from a trader using banned software.</p>
<h3>6. Hitting the profit target does not guarantee the next account</h3>
<p>You must meet the trading target and follow our rules. We may pause your move to Phase 2 or a funded account while we check suspicious activity. We may also pause further account assignments.</p>
<p>If we ask for relevant trading records or an explanation, you must reasonably help us with the review.</p>
<h3>7. What happens if we confirm a serious rule breach?</h3>
<p>Subject to the law, NairaPips may:</p>
<ul><li>Cancel the affected challenge result.</li><li>Stop you from moving to the next phase.</li><li>Withdraw a funded account already issued to you.</li><li>End your participation in NairaPips programmes.</li></ul>
<p>We will tell you the reason and how to ask us to review the decision.</p>
<h3>8. Your existing account terms still matter</h3>
<p class="np-policy-foot">This policy covers Challenge and Funded accounts under the terms that apply to your account, including any required notice and agreement. Earlier trading is checked against the rules that applied at that time. This notice does not change your purchased account’s profit targets, drawdown limits, profit share, payout cycles, profit cap or payout schedule.</p>
</section>`}
function profileDocument(){
 const doc=document.createElement('template');doc.innerHTML=profileCore();
 const rules=doc.content.querySelector('#profile-trading-rules');
 if(rules){
  // Replace the obsolete blanket cap statement without changing any saved contract.
  for(const block of Array.from(rules.children)){
   if(block.textContent.includes('Maximum Profit Cycle — 15%'))block.innerHTML='<div style="font-weight:800;color:var(--gold)">Your purchased account rules</div><p>Use the rules saved for the account you bought. Check your dashboard for its profit target, loss limit, profit share, profit cap, payout cycles and payout dates. Different plans can have different rules.</p>';
  }
  rules.insertAdjacentHTML('afterbegin',policy());
 }
 return doc;
}
window.renderProfile=function(){
 const doc=document.createElement('template');doc.innerHTML=profileCore();
 doc.content.querySelector('#profile-trading-rules')?.remove();
 return doc.innerHTML.replaceAll('Profile Settings / Trading Rules','Profile Settings').replaceAll('Your account information and trading rules','Your account information, password and notification settings');
};
window.renderSidebar=function(...args){
 const html=sidebarCore.apply(this,args).replaceAll('Profile Settings / Trading Rules','Profile Settings');
 const button='<button type="button" aria-label="Policy &amp; Trading Rules" class="nav-item np-policy-nav '+(SESSION.currentTab==='policyRules'?'active':'')+'" onclick="setTab(\'policyRules\')"><span class="nav-icon" aria-hidden="true">▤</span>Policy &amp; Trading Rules</button>';
 return html.replace(/(<nav\b[^>]*>)/,(_match,opening)=>opening+button);
};
window.renderMain=function(...args){
 if(SESSION.currentTab!=='policyRules')return mainCore.apply(this,args);
 const doc=profileDocument(),rules=doc.content.querySelector('#profile-trading-rules');
 if(rules){const heading=rules.querySelector('.card-title');if(heading)heading.textContent='Trading Rules';}
 return '<main class="main module-policyRules" data-module="policyRules"><div class="topbar"><div class="topbar-greeting"><h1>Policy &amp; Trading Rules</h1><div class="sub">Simple rules for how you may trade and move to the next stage.</div></div></div>'+(rules?rules.outerHTML:policy())+'</main>';
};
window.setTab=function(name,...args){
 if(name!=='policyRules'){
  if(location.hash==='#policy-rules')history.replaceState(null,'',location.pathname+location.search);
  return navigate.call(this,name,...args);
 }
 SESSION.currentTab=name;history.replaceState(null,'',location.pathname+location.search+'#policy-rules');renderApp();
};
// Update the already-painted dashboard too; do not wait for another account refresh.
let frame=0,hashOpened=false;
function visibleEntry(){
 frame=0;
 const nav=document.querySelector('.sidebar nav');
 if(nav&&!nav.querySelector('.np-policy-nav'))nav.insertAdjacentHTML('afterbegin','<button type="button" class="nav-item np-policy-nav" onclick="setTab(\'policyRules\')" aria-label="Policy &amp; Trading Rules">▤ Policy &amp; Trading Rules</button>');
 const main=document.querySelector('main.module-dashboard,main[data-module="dashboard"]');
 if(main&&!main.querySelector('[data-policy-home]')){
  const entry=document.createElement('section');entry.dataset.policyHome='';entry.className='card mb-4';
  entry.style.cssText='border:1px solid #d4af37;padding:16px;margin:12px 0 18px;max-width:100%;box-sizing:border-box';
  entry.innerHTML='<h2 style="color:#ffdc72;font-size:20px;margin:0 0 7px">Policy &amp; Trading Rules</h2><p style="margin:0 0 12px;color:#e5e7eb">Read the rules before you buy an account or trade.</p><button type="button" class="btn btn-gold" onclick="setTab(\'policyRules\')">Open Policy &amp; Trading Rules</button>';
  const head=main.querySelector('.topbar');if(head)head.after(entry);else main.prepend(entry);
 }
 if(typeof SESSION!=='undefined'&&SESSION.currentTab==='profile'){
  document.getElementById('profile-trading-rules')?.remove();
  document.querySelectorAll('main h1,.sidebar .nav-item').forEach(node=>{if(node.textContent.includes('Profile Settings / Trading Rules'))node.textContent=node.textContent.replace('Profile Settings / Trading Rules','Profile Settings')});
 }
 if(!hashOpened&&location.hash==='#policy-rules'&&typeof SESSION!=='undefined'&&SESSION.auth_token&&SESSION.trader?.id){hashOpened=true;setTab('policyRules');}
}
function scheduleEntry(){if(!frame)frame=requestAnimationFrame(visibleEntry)}
if(document.body){new MutationObserver(scheduleEntry).observe(document.body,{childList:true,subtree:true});scheduleEntry();}
else document.addEventListener('DOMContentLoaded',()=>{new MutationObserver(scheduleEntry).observe(document.body,{childList:true,subtree:true});scheduleEntry()},{once:true});
})();
