const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',args:['--no-sandbox']});try{
 const page=await browser.newPage();await page.clock.install({time:new Date('2026-12-02T23:30:00Z')});
 await page.setContent('<main><section><div><label>From<input id="np-sales-from"></label><label>Through<input id="np-sales-to"></label></div></section><div id="np-sales-result"></div></main>');
 await page.evaluate(()=>{window.npSalesScopedReportV224=r=>r;window.calls=[];window.changed=0;window.npSalesDatesChanged=()=>changed++;window.loadSalesOutcomes=()=>calls.push([document.getElementById('np-sales-from').value,document.getElementById('np-sales-to').value]);});
 await page.addScriptTag({content:fs.readFileSync('website-downloads/sales-live-finance.js','utf8')});
 for(const [label,range] of [['Today',['03/12/2026','03/12/2026']],['Yesterday',['02/12/2026','02/12/2026']],['This Week',['30/11/2026','03/12/2026']],['This Month',['01/12/2026','03/12/2026']]]){await page.getByRole('button',{name:label,exact:true}).click();assert.deepEqual(await page.evaluate(()=>calls.at(-1)),range)}
 await page.clock.setSystemTime(new Date('2027-01-03T10:00:00Z'));await page.getByRole('button',{name:'This Week',exact:true}).click();assert.deepEqual(await page.evaluate(()=>calls.at(-1)),['28/12/2026','03/01/2027']);
 await page.getByRole('button',{name:'This Month',exact:true}).click();assert.deepEqual(await page.evaluate(()=>calls.at(-1)),['01/01/2027','03/01/2027']);await page.clock.setSystemTime(new Date('2027-01-01T00:00:00Z'));await page.getByRole('button',{name:'Yesterday',exact:true}).click();assert.deepEqual(await page.evaluate(()=>calls.at(-1)),['31/12/2026','31/12/2026']);assert.equal(await page.evaluate(()=>changed),7);
 await page.setViewportSize({width:320,height:800});assert(await page.locator('#np-sales-date-shortcuts').evaluate(n=>n.scrollWidth<=n.clientWidth+1));assert.equal(await page.locator('#np-sales-date-shortcuts').count(),1);
 console.log('PASS: report shortcuts use Nigerian midnight, Monday weeks, month/year boundaries, direct report refresh and mobile wrapping.');
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
