const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 const p=await browser.newPage();await p.clock.install();await p.setContent('<main id="content"></main>');
 await p.evaluate(()=>{window.SESSION={token:'fixture',admin:{id:'owner'},currentMod:'overview'};window.esc=String;window.renderOverview=()=>{};window.npOpenTrader360=()=>{};window.calls=0;window.api=()=>{calls++;return new Promise(()=>{})}});
 await p.addScriptTag({content:fs.readFileSync('website-downloads/business-overview.js','utf8')});await p.evaluate(()=>renderOverview());
 await p.clock.fastForward(20001);await p.waitForFunction(()=>!document.querySelector('#business-overview-refresh').disabled);
 assert((await p.locator('#content').textContent()).includes('timed out'));assert(!(await p.locator('#content').textContent()).includes('Refreshing complete snapshot'));
 const before=await p.evaluate(()=>calls);await p.clock.fastForward(30001);assert.equal(await p.evaluate(()=>calls),before);
 await p.evaluate(()=>{window.api=async()=>{calls++;throw Error('Failed to fetch')}});await p.getByRole('button',{name:'↻ Refresh',exact:true}).click();await p.waitForFunction(()=>document.querySelector('#content').textContent.includes('dashboard connection failed'));
 assert(!(await p.locator('#content').textContent()).includes('Refreshing complete snapshot'));
 // Old cPanel timers call the same global refresher; they must not multiply reads.
 await p.evaluate(()=>{npRefreshBusinessOverview(false);npRefreshBusinessOverview(false)});assert.equal(await p.evaluate(()=>calls),before+1);
 console.log('PASS: hung request ends at20sec, refresh re-enables, failure retries back off, old timers do not duplicate reads.');
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
