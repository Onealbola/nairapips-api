const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 for(const width of [320,390,768]){
 const page=await browser.newPage({viewport:{width,height:740},isMobile:true,hasTouch:true});
 await page.route('**/*',r=>{if(r.request().url()==='https://fixture.invalid/')return r.fulfill({contentType:'text/html',body:fs.readFileSync('website-downloads/trader_clean.html','utf8')});return r.fulfill({contentType:r.request().resourceType()==='script'?'application/javascript':'application/json',body:r.request().resourceType()==='script'?'':'{"success":false}'})});
 await page.goto('https://fixture.invalid/',{waitUntil:'domcontentloaded'});
 await page.evaluate(()=>{
  const trader={id:'mobile-test',name:'Mobile Trader',email:'mobile@example.invalid'},account={id:'account',trader_id:'mobile-test',stage:'phase1',account_status:'assigned_active',mt5_login:'123456789',mt5_server:'Demo',account_size:500000,start_balance:500000,current_balance:500000,current_equity:500000};
  SESSION.trader=trader;SESSION.data={trader,current_account:account};SESSION.auth_token='fixture-token';SESSION.allAccounts=[account];SESSION.currentTab='accounts';SESSION.selectedAccountId=account.id;SESSION.moduleLoaded={};SESSION.moduleLoading={};startPolling=()=>{};
  window.requests=[];window.optionalDone=false;window.safeFetchJson=async(url)=>{requests.push(url);if(url.includes('/trader_accounts?')){await new Promise(r=>setTimeout(r,100));return [{...account,mt5_login:'987654321'}]}return new Promise(resolve=>{(window.optionalResolvers||=[]).push(()=>resolve({offers:[],actions:[],opportunities:[]}))})};
  renderApp();
 });
 await page.addScriptTag({content:fs.readFileSync('website-downloads/trader-navigation.js','utf8')});
 const duration=await page.evaluate(async()=>{const started=performance.now();await Promise.all(['accounts','mt5vault','progress','dashboard'].map(loadTraderModuleData));return performance.now()-started});
 assert(duration<1500,'Accounts blocked on optional requests: '+duration);assert.equal(await page.evaluate(()=>requests.filter(u=>u.includes('/trader_accounts?')).length),1);
 assert((await page.locator('main').innerText()).includes('987654321'),'Updated account not painted');
 assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),'Mobile horizontal overflow');
 await page.evaluate(()=>{document.querySelector('[onclick="setTab(\'mt5vault\')"]')?.click()});
 await page.waitForFunction(()=>SESSION.currentTab==='mt5vault');
 assert.equal(await page.evaluate(()=>requests.filter(u=>u.includes('/trader_accounts?')).length),1);
 console.log('PASS mobile width '+width+': account paint '+Math.round(duration)+'ms with optional services still pending; navigation reuses account read.');
 await page.close();
 }
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
