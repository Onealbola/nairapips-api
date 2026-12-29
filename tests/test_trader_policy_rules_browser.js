const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 for(const width of [320,390,768,1440]){
  const page=await browser.newPage({viewport:{width,height:900},hasTouch:width<900,isMobile:width<900});
  await page.route('**/*',route=>{
   if(route.request().url()==='https://policy.fixture.invalid/')return route.fulfill({contentType:'text/html',body:fs.readFileSync('website-downloads/trader_clean.html','utf8')});
   return route.fulfill({contentType:route.request().resourceType()==='script'?'application/javascript':'application/json',body:route.request().resourceType()==='script'?'':'{"success":false,"data":[]}'});
  });
  await page.goto('https://policy.fixture.invalid/',{waitUntil:'domcontentloaded'});
  await page.evaluate(()=>{SESSION.trader={id:'policy-fixture',name:'Test Trader'};SESSION.data={trader:SESSION.trader};SESSION.currentTab='profile';SESSION.allAccounts=[];startPolling=()=>{};window.moduleReads=0;loadTraderModuleData=async()=>{moduleReads++};});
  await page.addScriptTag({content:fs.readFileSync('website-downloads/trader-policy-rules.js','utf8')});
  await page.evaluate(()=>renderApp());
  assert.equal(await page.locator('#profile-trading-rules [data-policy-version]').count(),1);
  assert((await page.locator('#profile-trading-rules').textContent()).includes('No waiting time between trades'));
  assert(!(await page.locator('#profile-trading-rules').innerText()).includes('Maximum Profit Cycle — 15%'));
  assert(await page.locator('#profile-current-password').count(),'Keep existing profile security controls');
  const count=await page.evaluate(()=>moduleReads);
  if(width<900){await page.getByRole('button',{name:'More',exact:true}).click();}
  await page.getByRole('button',{name:'Policy & Rules',exact:true}).click();
  await page.waitForSelector('main[data-module="policyRules"]');
  const text=await page.locator('main').innerText();
  for(const phrase of ['Make your own trading decisions','No waiting time between trades','Closing trades by hand','take-profit','review','29 December 2026','Synthetic & Crypto'])assert(text.toLowerCase().includes(phrase.toLowerCase()),'Missing '+phrase);
  assert.equal(await page.evaluate(()=>moduleReads),count,'Opening policy must not load trading/account APIs');
  assert.equal(await page.locator('[data-policy-version]').count(),1);
  assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),'Overflow '+width);
  assert.equal(await page.locator('main input[type=checkbox]').count(),0,'No false acceptance control');
  await page.evaluate(()=>setTab('profile'));
  assert.equal(await page.locator('#profile-trading-rules [data-policy-version]').count(),1,'No duplicate sections after navigation');
  await page.close();
 }
 console.log('PASS: profile policy + dedicated menu module, mobile navigation, no duplicate content, no trading reads or fake acceptance, original profile controls preserved.');
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
