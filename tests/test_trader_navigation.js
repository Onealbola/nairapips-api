const vm=require('vm'),fs=require('fs'),assert=require('assert');
const flush=()=>new Promise(r=>setImmediate(r));
(async()=>{
 const calls=[],wait=[],paint=[];let originalCalls=0;
 const c={window:null,document:{hidden:false,querySelector:()=>null,activeElement:null,createElement:()=>({}),head:{append:()=>{}}},Date,Promise,console,encodeURIComponent,URL,location:{href:"https://site.invalid"},
 SESSION:{auth_token:'first-token',currentTab:'accounts',data:{trader:{id:'one'},current_account:{id:'a',trader_id:'one'}},allAccounts:[],moduleLoaded:{},moduleLoading:{}},API:'https://api.invalid',setTab:()=>{},loadTraderModuleData:async()=>{originalCalls++},
 renderApp:()=>paint.push(c.SESSION.currentTab),npMergeResetOpportunities:r=>r,npMergeAccountRows:(...groups)=>Object.values(groups.flat().reduce((m,a)=>{m[a.id]={...m[a.id],...a};return m},{})),npApplyAccountDisplaySafety:()=>{},npEnforceFundedAuthorityLockV142:()=>{},npFinalFundedWaitingCleanupV141:()=>{},
 safeFetchJson:(url)=>{calls.push(url);return new Promise((resolve,reject)=>wait.push({url,resolve,reject}))}};c.window=c;vm.createContext(c);vm.runInContext(fs.readFileSync('website-downloads/trader-navigation.js','utf8'),c);
 const a=c.loadTraderModuleData('accounts'),b=c.loadTraderModuleData('mt5vault'),d=c.loadTraderModuleData('dashboard');
 assert.strictEqual(a,b);assert.strictEqual(a,d);await flush();assert.equal(calls.length,1,'one critical request before optional work');
 wait[0].resolve({success:true,accounts:[{id:'a',trader_id:'one',current_equity:123},{id:'foreign',trader_id:'other'}]});
 await a;await flush();assert.equal(c.SESSION.allAccounts.length,1);assert.equal(c.SESSION.allAccounts[0].current_equity,123);assert(paint.length);assert.equal(calls.length,4);
 assert(c.SESSION.moduleLoaded.accounts&&c.SESSION.moduleLoaded.mt5vault&&c.SESSION.moduleLoaded.progress);
 await c.loadTraderModuleData('progress');assert.equal(calls.length,4,'switching tabs must not repeat shared work');
 // All optional reads are still pending: accounts must already be usable.
 assert.equal(wait.slice(1).length,3);
 c.document.querySelector=()=>({});const before=paint.length;
 wait[1].resolve({offers:[]});wait[2].resolve({opportunity:null});wait[3].resolve({actions:[]});await flush();assert.equal(paint.length,before,'do not repaint an open receipt modal');c.document.querySelector=()=>null;
 await c.loadTraderModuleData('payouts');assert.equal(originalCalls,1,'financial module keeps its authoritative loader');
 c.SESSION.moduleLoaded.accounts=false;const forced=c.loadTraderModuleData('accounts');await flush();assert.equal(calls.length,5,'explicit invalidation refreshes immediately');wait[4].reject(Error('offline'));await assert.rejects(forced);assert.equal(c.SESSION.moduleLoading.accounts,false);
 // A response from a previous trader cannot populate the newly signed-in session.
 const old=c.loadTraderModuleData('accounts');c.SESSION={auth_token:'second-token',currentTab:'accounts',data:{trader:{id:'two'}},allAccounts:[],moduleLoaded:{},moduleLoading:{}};
 const newer=c.loadTraderModuleData('accounts');await flush();wait[5].resolve([{id:'old',trader_id:'one'}]);await old;assert.equal(c.SESSION.allAccounts.length,0);
 wait[6].resolve([{id:'new',trader_id:'two'}]);await newer;assert.equal(c.SESSION.allAccounts[0].id,'new');
 console.log('PASS: one portfolio request across four tabs, optional reads do not block paint, explicit refresh works, financial loader unchanged, old-session responses ignored.');
})().catch(e=>{console.error(e);process.exit(1)});
