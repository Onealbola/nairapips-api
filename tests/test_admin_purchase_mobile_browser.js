const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 for(const file of ['admin_clean.html','admin_clean_cpanel.html','admin_clean_small.html']){
  const page=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true}),errors=[];page.on('pageerror',e=>errors.push(e.message));
  await page.route('**/*',route=>{const q=route.request(),u=new URL(q.url());
   if(u.hostname==='purchase-mobile.fixture.invalid'&&!u.pathname.startsWith('/admin-assets/'))return route.fulfill({contentType:'text/html',body:fs.readFileSync('website-downloads/'+file,'utf8')});
   if(u.pathname.startsWith('/admin-assets/'))return route.fulfill({contentType:'application/javascript',body:require('child_process').execFileSync('unzip',['-p','website-downloads/nairapips-admin-small.zip',u.pathname.slice(1)])});
   return route.fulfill({contentType:q.resourceType()==='script'?'application/javascript':'application/json',body:q.resourceType()==='script'?'':'{"success":false,"data":[]}'});
  });
  await page.goto('https://purchase-mobile.fixture.invalid/',{waitUntil:'domcontentloaded'});
  await page.evaluate(()=>{
   SESSION.admin={id:'fixture',role:'super_admin',permissions:'all',name:'Admin'};SESSION.token='fixture';SESSION.currentMod='purchases';
   SESSION.purchases=[{id:'pending',trader_name:'Amina Adewale',email:'amina.long@example.invalid',plan_name:'NGN 5,000,000 Both benefits',account_size:5000000,fee:40000,status:'pending',created_at:'2026-11-30T10:00:00Z',payment_proof_url:'https://proof.invalid/receipt.png'},
    {id:'approved',trader_name:'Bola Trader',email:'bola@example.invalid',plan_name:'PRO',account_size:1000000,fee:40000,status:'approved',mt5_login:'477799283',created_at:'2026-11-30T10:00:00Z',approved_at:'2026-11-30T11:00:00Z'},
    {id:'reset',trader_name:'Reset Trader',plan_name:'PHASE1 RESET',purchase_type:'reset',account_size:1500000,fee:6000,status:'pending',created_at:'2026-11-30T09:00:00Z'}];
   window.PURCHASE_FILTER_RANGE='all';window.PURCHASE_FILTER_STATUS='all';window.PURCHASE_FILTER_Q='';npRefreshPurchaseOperationsData=()=>{};npPurchaseAlertRefresh=()=>{};npCycleStart=()=>{};const finance=npFinanceSourceState();finance.data={purchases:SESSION.purchases,payouts:[],generated_at:new Date().toISOString()};finance.at=Date.now();renderApp();renderPurchases(true);
   window.purchaseClicks=[];approveAndAssign=(...args)=>purchaseClicks.push(['approve',...args]);rejectPurchase=(...args)=>purchaseClicks.push(['reject',...args]);
  });
  await page.waitForTimeout(200);const before=await page.locator('button').filter({hasText:'Approve + Auto Assign'}).evaluate(el=>({width:el.getBoundingClientRect().width,height:el.getBoundingClientRect().height}));
  await page.addScriptTag({content:fs.readFileSync('website-downloads/admin-layout.js','utf8')});await page.waitForSelector('.np-purchase-table');
  for(const width of [320,390,430,768,1440]){
   await page.setViewportSize({width,height:950});await page.waitForTimeout(60);
   const layout=await page.evaluate(()=>{const table=document.querySelector('.np-purchase-table'),wrap=table.parentElement;return {pageWidth:document.documentElement.scrollWidth,viewport:innerWidth,table:table.getBoundingClientRect().width,wrapper:wrap.getBoundingClientRect().width,rows:[...table.tBodies[0].rows].map(r=>r.getBoundingClientRect().height),buttons:[...table.querySelectorAll('.row-actions button')].map(b=>({height:b.getBoundingClientRect().height,width:b.getBoundingClientRect().width,whiteSpace:getComputedStyle(b).whiteSpace}))}});
   assert(layout.pageWidth<=layout.viewport+1,JSON.stringify(layout));assert(layout.table>=1840);assert(layout.wrapper<=width);assert(layout.rows.every(h=>h<200),'Rows too tall '+JSON.stringify(layout));assert(layout.buttons.every(b=>b.width>=200&&b.height<=65&&b.whiteSpace==='nowrap'),JSON.stringify(layout));
  }
  await page.setViewportSize({width:390,height:950});await page.locator('button').filter({hasText:'Approve + Auto Assign'}).click();assert.equal((await page.evaluate(()=>purchaseClicks))[0][1],'pending');await page.locator('.np-purchase-table .row-actions .btn-red').first().click();assert.deepEqual((await page.evaluate(()=>purchaseClicks))[1],['reject','pending']);
  await page.locator('.np-purchase-table').screenshot({path:'/tmp/purchase-table-'+file+'.png'});await page.screenshot({path:'/tmp/purchase-mobile-'+file+'.png',fullPage:true});
  await page.evaluate(()=>renderPurchases(true));await page.waitForSelector('.np-purchase-table');assert.equal(await page.locator('.np-purchase-table').count(),1,'Future refreshes must be enhanced');assert.deepEqual(errors,[]);console.log(file,JSON.stringify(before),'-> readable buttons, compact rows, bounded swipe and working actions');await page.close();
 }
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
