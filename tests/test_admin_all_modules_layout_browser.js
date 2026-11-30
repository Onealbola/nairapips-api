const {chromium}=require('playwright');
const fs=require('fs'),assert=require('assert');

async function openPanel(browser,file){
 const page=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true});
 const errors=[];page.on('pageerror',e=>errors.push(e.message));
 const url='https://mobile.fixture.invalid/';
 await page.route('**/*',route=>{
  const req=route.request();
  if(req.url()===url)return route.fulfill({contentType:'text/html',body:fs.readFileSync('website-downloads/'+file,'utf8')});
  if(req.resourceType()==='script'&&new URL(req.url()).pathname.startsWith('/admin-assets/')){const asset=new URL(req.url()).pathname.slice(1);assert(!asset.includes('..'));return route.fulfill({contentType:'application/javascript',body:require('child_process').execFileSync('unzip',['-p','website-downloads/nairapips-admin-mobile.zip',asset])});}
  if(new URL(req.url()).pathname==='/public/community-workspace.js')return route.fulfill({contentType:'application/javascript',body:fs.readFileSync('website-downloads/admin-layout.js','utf8')+'\n'+fs.readFileSync('website-downloads/community.js','utf8')});
  if(req.resourceType()==='script')return route.fulfill({contentType:'application/javascript',body:''});
  if(new URL(req.url()).pathname.startsWith('/rest/v1/'))return route.fulfill({status:401,contentType:'application/json',body:'{"message":"Offline database fixture"}'});
  if(req.resourceType()==='stylesheet')return route.fulfill({contentType:'text/css',body:''});
  return route.fulfill({contentType:'application/json',body:JSON.stringify({success:false,data:[],error:'Offline mobile test'})});
 });
 await page.goto(url,{waitUntil:'domcontentloaded'});
 return {page,errors};
}
async function fits(page,label){
 await page.waitForTimeout(60);
 const result=await page.evaluate(()=>({width:innerWidth,scroll:document.documentElement.scrollWidth,overflow:[...document.querySelectorAll('main *')].filter(n=>{const r=n.getBoundingClientRect();return r.width&&r.right>innerWidth+1&&!n.closest('.np-table-scroll,.np-admin-ledger-scroll')&&!function(){let p=n.parentElement;while(p&&p.id!=='content'){if(['auto','scroll','hidden'].includes(getComputedStyle(p).overflowX)&&p.scrollWidth>p.clientWidth+1)return true;p=p.parentElement}return false}();}).slice(0,5).map(n=>n.className)}));
 assert(result.scroll<=result.width+1,label+': '+JSON.stringify(result));
}
(async()=>{
 const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});
 try{
 const {page,errors}=await openPanel(browser,'admin_clean_small.html');
 await page.evaluate(()=>{
  SESSION.token='fixture';SESSION.admin={id:'fixture',role:'super_admin',permissions:'all',name:'Mobile Administrator'};
  const account={id:'admin-mobile-account',trader_id:'admin-mobile-trader',stage:'funded',account_status:'assigned_active',status:'active',mt5_login:'987654321',account_size:50000000,start_balance:50000000,current_balance:50123456.78,current_equity:50123456.78,created_at:'2026-11-17T08:00:00Z'};
  SESSION.mt5Pool=[{id:'pool-1',mt5_login:'477913167',mt5_server:'Exness-MT5Trial9',plan_name:'STARTER',account_size:1500000,pool_class:'phase',status:'available'},{id:'pool-2',mt5_login:'486317753',mt5_server:'Exness-MT5Trial10',plan_name:'LEGEND',account_size:5000000,pool_class:'funded',status:'available'}];
  SESSION.traders=[{id:'admin-mobile-trader',name:'Amina Adewale Abiodun Joseph',email:'longcustomeraddress@example.invalid',current_account:account,stage:'funded',created_at:'2026-11-17T08:00:00Z'}];SESSION.traderAccounts=[account];SESSION.purchases=[{id:'purchase',trader_id:'admin-mobile-trader',trader_name:'Amina Adewale',account_size:5000000,fee:40000,plan_name:'LEGEND',status:'pending',created_at:'2026-11-30T08:00:00Z'}];const finance=npFinanceSourceState();finance.data={purchases:SESSION.purchases,payouts:[],generated_at:new Date().toISOString()};finance.at=Date.now();npFinanceLoad=async()=>{const state=npFinanceSourceState();state.data={purchases:SESSION.purchases,payouts:SESSION.payouts||[],generated_at:new Date().toISOString()};state.at=Date.now()};npRefreshPurchaseOperationsData=()=>{};npPurchaseAlertRefresh=()=>{};npCycleStart=()=>{};renderApp();
 });
 await page.locator('#content').waitFor();await page.evaluate(()=>{window.auditModuleErrors=[];const original=toast;toast=(message,...args)=>{if(String(message).startsWith('Module error:'))auditModuleErrors.push({module:SESSION.currentMod,message});return original(message,...args)}});
 const navModules=await page.locator('#np-admin-sidebar .nav[data-mod]').evaluateAll(nodes=>nodes.map(n=>n.dataset.mod));const modules=[...new Set([...navModules,...JSON.parse(fs.readFileSync('staff_modules.json','utf8')).map(m=>m.id)])];
 for(const width of [320,390,768,1440]){
  await page.setViewportSize({width,height:844});
  for(const mod of modules){
   await page.evaluate(mod=>setMod(mod),mod);await page.waitForTimeout(80);
   const tableWidths=await page.locator('.np-admin-ledger:not(.np-purchase-table)').evaluateAll(tables=>tables.map(t=>({actual:t.getBoundingClientRect().width,needed:parseFloat(t.style.getPropertyValue('--np-ledger-width'))})));assert(tableWidths.every(t=>t.actual>=t.needed-1),mod+' squeezed ledger '+JSON.stringify(tableWidths));
   const overflow=await page.evaluate(()=>[...document.querySelectorAll('#content,#content *')].filter(n=>{const r=n.getBoundingClientRect();return r.width&&r.right>innerWidth+1&&!n.closest('.np-table-scroll,.np-admin-ledger-scroll')&&!function(){let p=n.parentElement;while(p&&p.id!=='content'){if(['auto','scroll','hidden'].includes(getComputedStyle(p).overflowX)&&p.scrollWidth>p.clientWidth+1)return true;p=p.parentElement}return false}();}).slice(0,6).map(n=>({cls:n.className,width:n.getBoundingClientRect().width,right:n.getBoundingClientRect().right})));
   assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),mod+' page overflow at '+width);assert.equal(overflow.length,0,mod+' at '+width+': '+JSON.stringify(overflow));
  }
 }
 await page.setViewportSize({width:390,height:844});await page.evaluate(()=>{SESSION.currentMod='mt5pool';renderMT5Pool()});await page.waitForSelector('.np-admin-ledger');
 const values=await page.locator('.np-admin-ledger tbody tr:first-child td').evaluateAll(cells=>cells.slice(0,5).map(c=>({text:c.innerText,wrap:getComputedStyle(c).whiteSpace,width:c.getBoundingClientRect().width,height:c.getBoundingClientRect().height})));
 assert.equal(values[0].wrap,'nowrap');assert(values[0].width>=140);const badge=page.locator('.np-admin-ledger tbody .tag').first();assert.equal(await badge.evaluate(el=>getComputedStyle(el).whiteSpace),'nowrap');assert(await badge.evaluate(el=>el.getBoundingClientRect().height)<55);await page.screenshot({path:'/tmp/admin-all-mt5-pool.png',fullPage:true});
 console.log('Audited module count:',modules.length,'at four widths; MT5 cells:',JSON.stringify(values));
 const template=await page.evaluate(()=>{const native=window.btoa;renderOfferStrategies();const button=document.querySelector('[data-tpl-b64]');const value=button?JSON.parse(atob(button.dataset.tplB64)):null;openAutoTriggerModal({name:'Trader 💎 ₦ reward'});const prefilled=document.querySelector('[data-prefill-b64]');const restored=prefilled?JSON.parse(atob(prefilled.dataset.prefillB64)):null;return {value,restored,base64Restored:window.btoa===native,failures:auditModuleErrors}});assert(template.value,'Offer templates must render');assert.equal(template.restored.name,'Trader 💎 ₦ reward');assert(template.base64Restored,'Native base64 must be restored after template rendering');assert.deepEqual(template.failures,[]);await page.evaluate(()=>{document.querySelectorAll('.modal-bg').forEach(n=>n.remove());openCreateCodeModal()});assert(await page.locator('#nc-code').isVisible(),'Promo code modal must include its form');await page.evaluate(()=>document.querySelectorAll('.modal-bg').forEach(n=>n.remove()));await page.evaluate(()=>showCreateMT5());assert(await page.locator('#cm-login').isVisible(),'MT5 create form remains available');for(const width of [320,390,768]){await page.setViewportSize({width,height:950});assert(await page.locator('.modal-card').last().evaluate(d=>[...d.querySelectorAll('input,select,textarea,button')].every(n=>{const r=n.getBoundingClientRect();return !r.width||(r.left>=0&&r.right<=innerWidth+1)})),'MT5 modal controls overflow '+width)}assert.deepEqual(errors,[]);console.log('PASS: all admin modules fit phone/tablet/desktop, populated MT5 columns preserve logins, badges, plans and amounts.');
 }finally{await browser.close();}
})().catch(e=>{console.error(e);process.exit(1);});
