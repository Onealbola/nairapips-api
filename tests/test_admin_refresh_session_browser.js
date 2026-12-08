// Full HTML boot: later modules must load before restoring an existing session.
const {chromium}=require('playwright');
const fs=require('fs'),path=require('path'),assert=require('assert');
(async()=>{
 const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});
 try{
  for(const file of ['admin_clean.html','admin_clean_cpanel.html','split-legacy']){
   let html=fs.readFileSync(path.join(__dirname,'../website-downloads',file==='split-legacy'?'admin_clean_cpanel.html':file),'utf8');
   const scripts=new Map();
   if(file==='split-legacy'){
    // Reproduce the deployed split package's eager catalog request before UI boot.
    html=html.replace("if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',npLoadStaffModuleCatalog,{once:true});else npLoadStaffModuleCatalog();",'npLoadStaffModuleCatalog();').replace('function npLoadStaffModuleCatalog(){if(!SESSION.admin||!SESSION.token)return;','function npLoadStaffModuleCatalog(){');
    html=html.replace(/<script\b([^>]*)>([\s\S]*?)<\/script>/gi,(all,attrs,code)=>{if(!code.trim()||/type\s*=/.test(attrs))return all;const name='/split-'+scripts.size+'.js';scripts.set(name,code);return '<script'+attrs+' src="'+name+'"></script>'});
   }
   for(const recoveryOnly of [false,true]){
    const page=await browser.newPage();const errors=[];page.on('pageerror',e=>errors.push(e.message));
    await page.route('**/*',route=>{
     const url=new URL(route.request().url());
     if(scripts.has(url.pathname))return route.fulfill({contentType:'application/javascript',body:scripts.get(url.pathname)});
     if(url.pathname==='/public/community-workspace.js')return route.fulfill({contentType:'application/javascript',body:['admin-transfer.js','admin-session-boot.js','admin-layout.js','sales-live-finance.js','referral-payout-admin.js','admin-foreground-reads.js','business-overview.js','community.js'].map(f=>fs.readFileSync(path.join(__dirname,'../website-downloads',f),'utf8')).join('\n')});
     if(url.hostname==='panel.test')return route.fulfill({contentType:'text/html',body:url.pathname==='/setup'?'<!doctype html><title>Setup</title>':html});
     if(url.pathname==='/admin/auth_check'||(url.pathname.startsWith('/admin/')&&!route.request().headers().authorization))return route.fulfill({status:401,contentType:'application/json',body:JSON.stringify({success:false,error:'Admin authentication is required'})});
     return route.fulfill({status:503,contentType:'application/json',body:JSON.stringify({success:false,error:'Temporary outage'})});
    });
    await page.goto('https://panel.test/setup');
    await page.evaluate(recoveryOnly=>{
     const payload=JSON.stringify({admin:{id:'fixture',name:'Owner',role:'super_admin'},token:'fixture-token',saved_at:Date.now()});
     localStorage.setItem('nairapips_admin_session_recovery',payload);
     if(!recoveryOnly)sessionStorage.setItem('nairapips_admin_session',payload);
    },recoveryOnly);
    await page.goto('https://panel.test/admin');
    const cdp=await page.context().newCDPSession(page);await cdp.send('Network.setCacheDisabled',{cacheDisabled:true});
    for(let i=0;i<3;i++){
     await page.waitForFunction(()=>document.querySelector('.app')&&!document.querySelector('#li-user'));
     assert.equal(await page.evaluate(()=>JSON.parse(sessionStorage.getItem('nairapips_admin_session')).token),'fixture-token');
     const target=i%2?'mt5pool':'salesOutcomes';
     await page.evaluate(target=>setMod(target),target);
     assert.equal(await page.evaluate(()=>SESSION.currentMod),target);
     assert.equal(new URL(page.url()).searchParams.get('np_module'),target);
     if(i===0)await page.addInitScript(()=>sessionStorage.removeItem('nairapips_admin_workspace_location'));
     await page.reload({waitUntil:'load'});
     await page.waitForFunction(target=>SESSION.currentMod===target,target);
     assert.equal(await page.evaluate(()=>JSON.parse(sessionStorage.getItem('nairapips_admin_workspace_location')).module),target);
    }
    await page.evaluate(()=>history.replaceState(null,'','/admin'));
    await page.addInitScript(()=>sessionStorage.setItem('nairapips_admin_workspace_location',JSON.stringify({admin_id:'another-staff',module:'payouts'})));
    await page.reload({waitUntil:'load'});
    await page.waitForFunction(()=>SESSION.admin&&document.querySelector('.app'));
    assert.equal(await page.evaluate(()=>SESSION.currentMod),'overview','Another staff identity must not inherit workspace location');
    assert.deepEqual(errors,[]);
    await page.evaluate(()=>logout());
    assert.equal(await page.locator('#li-user').count(),1);
    assert.equal(await page.evaluate(()=>sessionStorage.getItem('nairapips_admin_workspace_location')),null,'Sign-out clears the prior staff workspace');
    assert.equal(await page.evaluate(()=>sessionStorage.getItem('nairapips_admin_session')||localStorage.getItem('nairapips_admin_session_recovery')),null);
    await page.reload({waitUntil:'load'});
    assert.equal(await page.locator('#li-user').count(),1,'Explicit sign-out must survive refresh');
    await page.evaluate(()=>{
     SESSION.admin={id:'fixture',role:'super_admin'};SESSION.token='expired-fixture';npSaveAdminSession();
     return api('/admin/auth_check').catch(()=>{});
    });
    await page.waitForFunction(()=>!SESSION.token);
    assert.equal(await page.evaluate(()=>sessionStorage.getItem('nairapips_admin_session')||localStorage.getItem('nairapips_admin_session_recovery')),null,'Confirmed rejection must clear expired credentials');
    await page.close();
   }
  }
  console.log('PASS: full and legacy split admin files retain login and active modules across cache-disabled reloads, storage recovery and backend outages; workspace stays tab/identity scoped; explicit sign-out clears both stores.');
 }finally{await browser.close();}
})().catch(e=>{console.error(e);process.exit(1)});
