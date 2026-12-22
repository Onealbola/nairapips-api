const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 for(const blocked of [false,true]){
 const page=await browser.newPage({viewport:{width:390,height:844}});const calls=[];
 if(blocked)await page.addInitScript(()=>{if(location.hostname==='nairapips-api.onrender.com')Object.defineProperty(window,'sessionStorage',{get(){throw Error('storage unavailable')}})});
 await page.route('**/*',async route=>{const req=route.request(),u=new URL(req.url());
 if(u.hostname==='nairapips.com')return route.fulfill({contentType:'text/html',body:'<!doctype html><html><head></head><body><button onclick="setTab(\'referrals\')">Referrals</button></body></html>'});
 if(u.pathname==='/dashboard/referral.html'){
  assert.equal(req.method(),'POST');const form=new URLSearchParams(req.postData());assert.equal(form.get('trader_id'),'owner');assert.equal(form.get('auth_token'),'fixture-session');assert.equal(u.search,'');
  return route.fulfill({contentType:'text/html',body:fs.readFileSync('/tmp/np-referral-handoff-fixture.html','utf8')});
 }
 if(u.pathname.startsWith('/np2_referral/')){
  calls.push(req);assert.equal(req.headers().authorization,'Bearer fixture-session');
  const data=u.pathname.endsWith('/profile')?{profile:{code:'TEST01'},code:'TEST01',referral_link:'https://nairapips.com/dashboard/register.html?ref=TEST01'}:{};
  return route.fulfill({contentType:'application/json',body:JSON.stringify({success:true,data})});
 }
 return route.fulfill({status:404,body:''});
 });
 await page.goto('https://nairapips.com/dashboard/trader_clean.html');
 await page.evaluate(()=>{window.API='https://nairapips-api.onrender.com';window.SESSION={data:{trader:{id:'owner'}},auth_token:'fixture-session'};window.loadTraderModuleData=()=>{};window.safeFetchJson=()=>{};window.setTab=()=>{throw Error('Old referral navigation used')};sessionStorage.setItem('np_trader',JSON.stringify({trader:{id:'owner'},token:'old-session'}));});
 await page.addScriptTag({content:fs.readFileSync('website-downloads/trader-navigation.js','utf8')});
 await page.getByRole('button',{name:'Referrals',exact:true}).click();
 await page.waitForFunction(()=>document.getElementById('profileStatus')?.textContent==='READY');
 assert.equal(await page.locator('#code').innerText(),'TEST01');assert(calls.length>=1);assert(!page.url().includes('fixture-session'));
 assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
 console.log('PASS: current session reaches referral page and authenticated profile; blocked storage='+blocked);
 await page.close();
 }
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
