/* Shared payout interaction repair. Financial authority remains server-side. */
(function(){
 if(window.NP_PAYOUT_INTERACTION_RELEASE||typeof submitPayout!=='function')return;
 window.NP_PAYOUT_INTERACTION_RELEASE='payout-interaction-20261216-v1';
 const ids=['po-amount','po-method','po-bank','po-acct','po-name','po-note'];
 const element=id=>document.getElementById(id);
 const identity=()=>String(SESSION.data?.trader?.id||'')+'|'+String(SESSION.auth_token||'')+'|'+String(npResolvePayoutAccount()?.id||'');
 let busy=false,uncertain='',painted='',lastMessage='';
 function message(text){
  lastMessage=text;
  const warning=element('po-warning');if(warning){warning.textContent=text;warning.setAttribute('role','status');warning.setAttribute('aria-live','polite');}
 }
 function controls(){
  const button=element('po-submit');if(!button)return;
  // Invalid inputs must remain tappable so submission can explain the problem.
  // Only an in-flight or unconfirmed mutation prevents another attempt.
  button.disabled=busy||uncertain===identity();
  button.type='button';
  button.textContent=busy?'Submitting payout…':uncertain===identity()?'Check payout history before retrying':'💰 Submit Payout Request';
 }
 const validate=validatePayoutForm;
 validatePayoutForm=function(){
  let valid=false;
  try{valid=validate();}catch(_error){message('Payout details could not be checked. Refresh this page and try again.');}
  if(uncertain===identity())message('Submission confirmation is delayed. Check Payout History or contact Admin before retrying.');
  controls();return valid;
 };
 const render=renderApp;
 renderApp=function(...args){
  const before=painted;
  const values=Object.fromEntries(ids.map(id=>[id,element(id)?.value]));
  const active=document.activeElement,focused=ids.includes(active?.id)?active.id:null;
  const result=render.apply(this,args),after=identity();
  if(before&&before===after){
   for(const id of ids)if(values[id]!==undefined&&element(id))element(id).value=values[id];
   if(focused&&element(focused))element(focused).focus({preventScroll:true});
  }
  painted=after;
  const amount=element('po-amount');
  if(amount){
   amount.step='0.01';
   const quote=npPayoutAvailable();
   if(!quote.verifying&&Number.isFinite(quote.available)){
    const label=amount.previousElementSibling;
    if(label)label.textContent='Amount (₦) · maximum '+Number(quote.available).toLocaleString('en-NG',{minimumFractionDigits:2,maximumFractionDigits:2});
   }
   validatePayoutForm();
  }
  controls();return result;
 };
 const submit=submitPayout;
 submitPayout=async function(){
  if(busy)return;
  if(uncertain===identity()){message('Submission confirmation is delayed. Check Payout History or contact Admin before retrying.');return;}
  if(!validatePayoutForm()){
   const text=element('po-warning')?.textContent||lastMessage||'Check the payout amount and payment details.';
   message(text);toast(text,'err');element('po-warning')?.scrollIntoView({block:'nearest',behavior:'smooth'});return;
  }
  busy=true;controls();
  try{return await submit();}
  catch(error){message(error?.message||'Payout could not be submitted.');toast(lastMessage,'err');}
  finally{busy=false;validatePayoutForm();controls();}
 };
 // Bound only this existing money POST; never retry a mutation automatically.
 const fetchOriginal=window.fetch.bind(window);
 window.fetch=async function(input,options){
  const url=typeof input==='string'?input:input?.url;
  if(!busy||url!==API+'/create_payout'||String(options?.method||'GET').toUpperCase()!=='POST')return fetchOriginal(input,options);
  const owner=identity(),controller=new AbortController();let timer;
  try{
   const response=await Promise.race([
    fetchOriginal(input,{...options,signal:controller.signal}),
    new Promise((_resolve,reject)=>{timer=setTimeout(()=>{controller.abort();reject(new Error('Submission confirmation is delayed. Check Payout History or contact Admin before retrying.'));},20000);})
   ]);
   if(owner!==identity())throw new Error('Your signed-in account changed. Check payout history after signing in again.');
   if(response.status>=500)throw new Error('The server could not confirm submission. Check Payout History or contact Admin before retrying.');
   if(response.ok){
    const data=await response.clone().json();
    const rows=Array.isArray(data)?data:Array.isArray(data.data)?data.data:[data.data];
    const payload=JSON.parse(options.body);
    if(data.success!==false&&!rows.some(row=>row?.id&&String(row.trader_account_id)===String(payload.trader_account_id)&&String(row.trader_id)===String(payload.trader_id)))throw new Error('Submission confirmation is incomplete. Check Payout History or contact Admin before retrying.');
   }
   return response;
  }catch(error){uncertain=owner;throw error;}
  finally{clearTimeout(timer);}
 };
 for(const event of ['input','change','focusout'])document.addEventListener(event,e=>{if(ids.includes(e.target?.id)&&element('po-submit'))validatePayoutForm();});
 painted=identity();if(element('po-submit'))validatePayoutForm();
})();
