const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 const page=await browser.newPage();await page.clock.install();
 await page.setContent('<button data-mod="affiliates">Affiliates</button><main id="content">Overview</main>');
 await page.evaluate(()=>{window.SESSION={token:'staff'};window.result={pending_count:3,requests:[{id:'np2:one',name:'Example',amount:7200}]};window.fail=false;window.setMod=name=>window.opened=name;window.api=async()=>{if(fail)throw Error('503');return {data:structuredClone(result)}}});
 await page.addScriptTag({content:fs.readFileSync('website-downloads/referral-payout-admin.js','utf8')});
 await page.waitForSelector('[data-referral-alert]');assert.equal(await page.locator('[data-referral-badge]').textContent(),'3');
 await page.getByRole('button',{name:'Review referral payouts'}).click();assert.equal(await page.evaluate(()=>opened),'affiliates');
 await page.getByRole('button',{name:'Dismiss',exact:true}).click();await page.clock.fastForward(30001);assert.equal(await page.locator('[data-referral-alert]').count(),0);
 await page.evaluate(()=>{result.pending_count=4;result.requests.unshift({id:'np2:two',name:'New <img src=x>',amount:5000})});await page.clock.fastForward(30001);await page.waitForSelector('[data-referral-alert]');assert((await page.locator('[data-referral-alert]').textContent()).includes('New referral payout request'));assert.equal(await page.locator('[data-referral-alert] img').count(),0);
 await page.evaluate(()=>fail=true);await page.clock.fastForward(30001);assert.equal(await page.locator('[data-referral-badge]').textContent(),'4');assert((await page.locator('[data-referral-badge]').getAttribute('title')).includes('Last confirmed'));
 await page.evaluate(()=>{fail=false;result={pending_count:0,requests:[]}});await page.clock.fastForward(30001);assert.equal(await page.locator('[data-referral-alert]').count(),0);assert(await page.locator('[data-referral-badge]').isHidden());
 await page.evaluate(()=>SESSION.token=null);await page.clock.fastForward(1001);assert.equal(await page.locator('[data-referral-badge]').count(),0);
 console.log('PASS: global pending alerts, review navigation, deduplication, safe text, failure retention, resolution and logout.');
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
