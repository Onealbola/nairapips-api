const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 const p=await browser.newPage();await p.clock.install();await p.setContent('<main id="content"></main>');
 await p.evaluate(()=>{window.SESSION={token:'fixture',admin:{id:'owner'}};window.API_URL='https://fixture.invalid';window.ADMIN_INFLIGHT=new Map();window.calls=[];window.hang=false;window.fetch=async(url,opts)=>{calls.push(url);if(url.includes('background')||hang)return new Promise(()=>{});return {ok:true,status:200,json:async()=>({success:true,purchases:[{id:'purchase',amount:7200}],payouts:[],generated_at:'2026-12-08T18:00:00Z'})}}});
 const html=fs.readFileSync('website-downloads/admin_clean.html','utf8');
 const queue=html.slice(html.indexOf('const NP_ADMIN_READ_QUEUE=[];'),html.indexOf('async function sb(',html.indexOf('const NP_ADMIN_READ_QUEUE=[];')));
 await p.addScriptTag({content:queue});await p.evaluate(()=>{api('/background-one');api('/background-two')});await p.waitForFunction(()=>calls.length===2);
 const finance=html.slice(html.indexOf('function npFinanceSourceState()'),html.indexOf('/* FINANCE_RULES_END */',html.indexOf('function npFinanceSourceState()')));
 await p.addScriptTag({content:finance});await p.addScriptTag({content:fs.readFileSync('website-downloads/admin-foreground-reads.js','utf8')});
 await p.evaluate(()=>npFinanceLoad());assert.equal(await p.evaluate(()=>npFinanceSourceState().data.purchases[0].amount),7200);assert.equal(await p.evaluate(()=>calls.length),3);
 await p.evaluate(()=>{window.hang=true;npFinanceSourceState().at=0;window.outcome='pending';npFinanceLoad().then(()=>outcome='resolved',e=>outcome=e.message)});await p.clock.fastForward(18001);await p.waitForFunction(()=>outcome!=='pending');assert((await p.evaluate(()=>outcome)).includes('timed out'));assert.equal(await p.evaluate(()=>npFinanceSourceState().pending),null);
 assert.equal(await p.evaluate(()=>npFinanceSourceState().data.purchases[0].amount),7200);
 // Older session responses must not reach the new session's ledger.
 await p.evaluate(()=>{window.hang=false;window.release=null;window.fetch=()=>new Promise(resolve=>release=resolve);window.outcome='pending';api('/admin/finance_source?nonce=next').then(()=>outcome='resolved',e=>outcome=e.message)});await p.waitForFunction(()=>release);
 await p.evaluate(()=>{SESSION.token='new-staff';release({ok:true,status:200,json:async()=>({success:true,purchases:[{id:'private'}],payouts:[]})})});await p.waitForFunction(()=>outcome!=='pending');assert((await p.evaluate(()=>outcome)).includes('session changed'));
 console.log('PASS: real legacy queue blocked by two background reads; financial ledger loads immediately via foreground path;18sec timeout releases state, preserves last records and rejects prior staff results.');
}finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
