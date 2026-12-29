/* Published conduct policy; presentation only, never a trading/account mutation. */
(function(){
'use strict';
if(window.NP_POLICY_RULES_RELEASE||typeof renderProfile!=='function')return;
window.NP_POLICY_RULES_RELEASE='NP-MANUAL-2026-12-29-v1';
const profileCore=renderProfile,mainCore=renderMain,sidebarCore=renderSidebar,navigate=setTab;
const style=document.createElement('style');
style.textContent='.np-policy{max-width:1000px;min-width:0;color:#eee;line-height:1.7;overflow-wrap:anywhere}.np-policy h2{font-size:23px;line-height:1.3;color:#ffdc72;margin:8px 0 14px}.np-policy h3{font-size:17px;line-height:1.4;margin:22px 0 7px;color:#fff}.np-policy p{margin:8px 0 12px}.np-policy ul{padding-left:22px;list-style:disc}.np-policy-version{font-size:12px;color:#c9c4b5}.np-policy-lead{border-left:3px solid #ffdc72;padding:12px 16px;background:#ffdc720b;font-weight:750}.module-policyRules{min-width:0}.module-policyRules>.card{max-width:1000px}.np-policy-foot{border-top:1px solid #ffffff24;padding-top:15px;margin-top:24px;font-size:13px;color:#c9c4b5}@media(max-width:600px){.np-policy h2{font-size:21px}.np-policy{font-size:14px}.module-policyRules .card{padding:16px!important}}';
document.head.append(style);
function policy(){return `<section class="np-policy" aria-labelledby="np-manual-policy-title" data-policy-version="NP-MANUAL-2026-12-29-v1">
<p class="np-policy-version">Policy version NP-MANUAL-2026-12-29-v1 · Published 29 December 2026</p>
<h2 id="np-manual-policy-title">Manual Trading Only; No Coordinated Execution or Circumvention</h2>
<p class="np-policy-lead">NairaPips accepts manual trading only. Automated, copied, coordinated or disguised execution used to accelerate evaluation results is prohibited.</p>
<h3>1. Personally make and execute trading decisions</h3>
<p>Traders must personally make and manually execute each trading decision on their own account. Expert advisers (EAs), trading robots, trade copiers, scripts, macros, AI execution systems, remote account-management services and any other tools or arrangements that automate or coordinate the opening, management or closure of trades are prohibited. This applies to paid, free, privately developed and publicly available software, regardless of its name.</p>
<h3>2. No coordinated trading or artificial account acceleration</h3>
<p>Traders must not use automated, copied, coordinated or artificially divided trading activity to accelerate profit targets, pass evaluation stages or obtain funded accounts. Prohibited practices include synchronising execution within or across accounts, coordinated position stacking, and splitting a larger intended position into multiple smaller orders to disguise prohibited execution or evade applicable risk limits.</p>
<p>Rapid grouped entries or closures may form part of a prohibited execution pattern. Manually closing trades that were opened through prohibited methods does not make that activity permissible.</p>
<h3>3. No timing loophole or circumvention</h3>
<p>Delaying, staggering, splitting or varying orders to conceal prohibited activity or evade compliance checks is prohibited. No minimum interval between entries or closures provides permission, an exemption or a safe harbour. Spacing trades further apart does not make prohibited automation, copying or coordination acceptable.</p>
<h3>4. Review of the complete trading pattern</h3>
<p>NairaPips may assess order sequencing, repeated position sizes, combined exposure, shared execution levels, repeated behaviour across evaluation stages and relationships between accounts. No single timing pattern alone establishes a violation.</p>
<p>Manually placed pending orders, stop-loss and take-profit instructions are permitted, subject to the account’s other rules. Trades closing together because their existing stop-loss or take-profit levels are reached do not, by themselves, establish prohibited software use. NairaPips-operated risk controls and staff actions are not prohibited trader software.</p>
<h3>5. Progression is subject to compliance verification</h3>
<p>Reaching a profit target does not create an unconditional entitlement to Phase 2 or a funded account. Where records indicate possible prohibited conduct, NairaPips may pause progression and further account assignment during a compliance review. Traders must reasonably cooperate with requests for relevant records and explanations.</p>
<h3>6. Established violations and review rights</h3>
<p>Where a material violation is established, NairaPips may invalidate the affected evaluation result, refuse further progression, withdraw an issued funded account or terminate participation in its programmes, subject to applicable law. The trader will receive the reason for the decision and instructions for requesting a review.</p>
<p class="np-policy-foot">This conduct policy applies to Challenge and Funded accounts in accordance with the applicable terms, notice and acceptance requirements. Activity before this publication is assessed against the terms applicable at that time. This notice does not change an existing purchase’s financial rules, targets, drawdown limits, profit share or payout schedule.</p>
</section>`}
function profileDocument(){
 const doc=document.createElement('template');doc.innerHTML=profileCore();
 const rules=doc.content.querySelector('#profile-trading-rules');
 if(rules){
  // Replace the obsolete blanket cap statement without changing any saved contract.
  for(const block of Array.from(rules.children)){
   if(block.textContent.includes('Maximum Profit Cycle — 15%'))block.innerHTML='<div style="font-weight:800;color:var(--gold)">Your purchased account rules</div><p>Your account’s saved purchase terms determine its profit targets, drawdown limits, permitted payout cycles, profit cap, profit share and payout schedule. Refer to the exact package and account information shown in your dashboard; a single universal percentage does not apply to every plan.</p>';
  }
  rules.insertAdjacentHTML('afterbegin',policy());
 }
 return doc;
}
window.renderProfile=function(){return profileDocument().innerHTML};
window.renderSidebar=function(...args){
 const html=sidebarCore.apply(this,args);
 const button='<button type="button" class="nav-item '+(SESSION.currentTab==='policyRules'?'active':'')+'" onclick="setTab(\'policyRules\')"><span class="nav-icon" aria-hidden="true">▤</span>Policy &amp; Rules</button>';
 return html.replace(/(<nav\b[^>]*>)/,(_match,opening)=>opening+button);
};
window.renderMain=function(...args){
 if(SESSION.currentTab!=='policyRules')return mainCore.apply(this,args);
 const doc=profileDocument(),rules=doc.content.querySelector('#profile-trading-rules');
 if(rules){const heading=rules.querySelector('.card-title');if(heading)heading.textContent='Trading Rules';}
 return '<main class="main module-policyRules" data-module="policyRules"><div class="topbar"><div class="topbar-greeting"><h1>Policy &amp; Rules</h1><div class="sub">Manual trading requirements, prohibited conduct and account rules.</div></div></div>'+(rules?rules.outerHTML:policy())+'</main>';
};
window.setTab=function(name,...args){
 if(name!=='policyRules')return navigate.call(this,name,...args);
 SESSION.currentTab=name;renderApp();
};
})();
