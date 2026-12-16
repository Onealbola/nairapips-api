const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert/strict');
(async()=>{
 const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});
 try{
  async function setup(mode='success'){
   console.log('Scenario:',mode);
   const page=await browser.newPage({viewport:{width:390,height:844}}),posts=[],errors=[];
   page.on('pageerror',e=>errors.push(e.message));
   await page.route('**/*',async route=>{
    const req=route.request();
    if(req.url()==='https://payout.fixture.invalid/')return route.fulfill({contentType:'text/html',body:fs.readFileSync('website-downloads/trader_clean.html','utf8')});
    if(req.url().endsWith('/create_payout')){
     posts.push(req.postDataJSON());
     if(mode==='timeout')return; // Browser AbortController must end the request.
     if(mode==='malformed')return route.fulfill({contentType:'application/json',body:'{}'});
     if(mode==='reject')return route.fulfill({status:403,contentType:'application/json',body:JSON.stringify({success:false,error:'Requested amount exceeds latest verified payout.'})});
     await new Promise(r=>setTimeout(r,100));
     return route.fulfill({contentType:'application/json',body:JSON.stringify({success:true,data:[{...posts.at(-1),id:'fixture-request'}],message:'Payout request received.'})});
    }
    return route.fulfill({contentType:req.resourceType()==='script'?'application/javascript':'application/json',body:req.resourceType()==='script'?'':'{"success":false,"data":[]}'});
   });
   await page.goto('https://payout.fixture.invalid/',{waitUntil:'domcontentloaded'});
   await page.evaluate(()=>{
    const a={id:'fixture-account',trader_id:'fixture-trader',mt5_login:'123456789',stage:'funded',account_status:'assigned_active',account_size:500000,start_balance:500000,current_balance:530811.02,current_equity:530811.02,started_at:'2026-12-15T07:58:42Z'};
    SESSION.auth_token='fixture-token';SESSION.bootstrap_url='';SESSION.currentTab='payouts';SESSION.selectedAccountId=a.id;SESSION.userSelectedAccountId=true;
    SESSION.trader={id:'fixture-trader',name:'Fixture trader'};SESSION.data={trader:SESSION.trader,current_account:a,payout_quotes:{[a.id]:{trader_account_id:a.id,verified:true,observed_at:new Date().toISOString(),start_balance:500000,current_equity:530811.02,verified_profit:30811.02,payout_split:60,available_payout:18486.61}}};
    SESSION.allAccounts=[a];SESSION.payouts=[{id:'old-paid',trader_account_id:'old-account',mt5_login:'old-login',status:'paid',amount:45000}];SESSION.moduleLoaded={payouts:true};SESSION.moduleLoading={};
    window.messages=[];toast=(message)=>messages.push(message);loadTraderModuleData=async()=>{};
    renderApp=()=>{document.getElementById('root').innerHTML=renderPayouts()};renderApp();
   });
   await page.addScriptTag({content:fs.readFileSync('website-downloads/payout-interaction.js','utf8')});
   return {page,posts,errors};
  }
  async function fill(page){for(const [id,v] of Object.entries({'po-amount':'18486.61','po-bank':'Fixture bank','po-acct':'0123456789','po-name':'Fixture trader'}))await page.locator('#'+id).fill(v);}
  {
   const {page,posts,errors}=await setup();const button=page.locator('#po-submit');
   assert(await button.isEnabled());await button.click();assert.equal(posts.length,0);assert((await page.locator('#po-warning').innerText()).includes('amount'));
   await fill(page);await page.evaluate(()=>renderApp());assert.equal(await page.locator('#po-amount').inputValue(),'18486.61');assert.equal(await page.locator('#po-acct').inputValue(),'0123456789');
   assert((await page.locator('#po-amount').evaluate(e=>e.previousElementSibling.textContent)).includes('18,486.61'));
   await button.click();assert.equal(await button.isDisabled(),true);await page.evaluate(()=>renderApp());assert(await button.isDisabled());
   await page.waitForFunction(()=>SESSION.payouts.some(p=>p.id==='fixture-request'));assert.equal(posts.length,1);assert.equal(posts[0].trader_account_id,'fixture-account');assert.equal(posts[0].amount,18486.61);
   assert.equal(await page.locator('#po-amount').count(),0,'confirmed request replaces form with its history');await page.evaluate(()=>submitPayout());assert.equal(posts.length,1,'open request cannot be submitted again');
   assert.deepEqual(errors,[]);await page.close();
  }
  {
   const {page,posts}=await setup();await fill(page);
   // Browser autofill can update a field without firing input: tap must validate.
   await page.evaluate(()=>{document.getElementById('po-bank').value='';validatePayoutForm();document.getElementById('po-bank').value='Autofilled bank'});
   await page.locator('#po-submit').click();await page.waitForFunction(()=>SESSION.payouts.some(p=>p.id==='fixture-request'));assert.equal(posts.length,1);await page.close();
  }
  {
   const {page,posts}=await setup();await fill(page);await page.evaluate(()=>{const q=SESSION.data.payout_quotes['fixture-account'];q.payout_schedule_met=false;q.payout_schedule_reason='Your weekly payout is not due.';renderApp()});
   // The actual HTML already includes the shared target/schedule wrapper.
  await page.locator('#po-submit').click();assert.equal(posts.length,0);assert((await page.locator('#po-warning').innerText()).includes('not due'));await page.close();
  }
  for(const mode of ['reject','malformed','timeout']){
   const {page,posts}=await setup(mode);await fill(page);
   if(mode==='timeout')await page.evaluate(()=>{const original=setTimeout;window.setTimeout=(fn,ms,...args)=>original(fn,ms===20000?40:ms,...args)});
   await page.locator('#po-submit').click();
   await page.waitForFunction(()=>messages.some(x=>x.startsWith('Failed:')));
   assert.equal(posts.length,1);
   if(mode==='reject'){assert(await page.locator('#po-submit').isEnabled());assert((await page.evaluate(()=>messages.join(' '))).includes('latest verified payout'));}
   else{assert(await page.locator('#po-submit').isDisabled());assert((await page.locator('#po-warning').innerText()).includes('confirmation'));await page.evaluate(()=>submitPayout());assert.equal(posts.length,1,'uncertain mutation never retries automatically');}
   assert.equal(await page.locator('#po-acct').inputValue(),'0123456789');await page.close();
  }
  {
   const {page,posts}=await setup();await fill(page);await page.evaluate(()=>{SESSION.data.trader={id:'other-trader'};renderApp()});assert.equal(await page.locator('#po-acct').inputValue(),'');assert.equal(posts.length,0);await page.close();
  }
  console.log('PASS: real payout form on mobile; visible validation, exact cents, refresh/autofill, single submission, paid-cycle isolation, schedule block, server rejection, timeout/unknown response, and owner isolation.');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exit(1)});
