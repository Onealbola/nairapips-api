const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert/strict');
(async()=>{const b=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 const page=await b.newPage();await page.setContent('<button id="approve" data-cycle-action="request" data-cycle-kind="payment" disabled>Approve</button><button id="renew" data-cycle-action="paid" data-cycle-kind="renewal" disabled>Renew</button>');
 await page.evaluate(()=>{
  window.SESSION={token:'fixture-token',admin:{id:'fixture-admin'},currentMod:'payouts'};window.API_URL='https://cycle.fixture.invalid';
  window.state={data:null};window.npCycleProgressState=()=>state;window.npCycleFresh=()=>false;
  window.npCycleApply=()=>document.querySelectorAll('button').forEach(el=>el.disabled=true);
  window.npCyclePreflight=async()=>{throw Error('global report failed')};
  window.requests=[];window.mode='good';window.release=null;
  window.fetch=async(url,options)=>{
   requests.push({url,options});
   if(mode==='slow')await new Promise(r=>release=r);
   if(mode==='hang')return new Promise(()=>{});
   if(mode==='offline')throw Error('Offline');
   const info={purchase_id:'purchase',blocked:mode==='blocked',reason:'Purchased cycles completed'};
   const body={success:true,data:{purchases:[{purchase_id:'purchase',verified:mode!=='unverified'}],payouts:mode==='missing'?{}:{request:info}}};
   return {ok:mode!=='denied',json:async()=>mode==='denied'?{success:false,error:'Permission denied'}:body};
  };
 });
 await page.addScriptTag({content:fs.readFileSync('website-downloads/payout-cycle-verification.js','utf8')});
 assert(await page.locator('#approve').isEnabled(),'unavailable global report does not prevent exact verification');assert(await page.locator('#renew').isDisabled(),'renewal behavior is unchanged');
 assert.equal(await page.evaluate(()=>npCyclePreflight('request')),true);
 const request=await page.evaluate(()=>requests.at(-1));assert(request.url.endsWith('?payout_id=request'));assert.equal(request.options.headers.Authorization,'Bearer fixture-token');assert.equal(request.options.cache,'no-store');assert.equal(request.options.method,'GET');
 for(const mode of ['blocked','unverified','missing','denied','offline']){
  const error=await page.evaluate(async mode=>{window.mode=mode;try{await npCyclePreflight('request');return ''}catch(e){return e.message}},mode);assert(error,mode+' fails closed');
 }
 await page.evaluate(()=>{mode='slow';window.pending=npCyclePreflight('request').then(()=>'',e=>e.message)});await page.waitForFunction(()=>!!release);await page.evaluate(()=>{SESSION.token='different-token';release()});assert((await page.evaluate(()=>pending)).includes('session changed'));
 await page.evaluate(()=>{mode='hang';const set=setTimeout;window.setTimeout=(f,ms,...args)=>set(f,ms===20000?20:ms,...args)});
 assert((await page.evaluate(()=>npCyclePreflight('request').then(()=>'',e=>e.message))).includes('timed out'));
 assert((await page.evaluate(()=>requests)).every(r=>r.options.method==='GET'),'verification never sends a payment mutation');
 console.log('PASS: scoped verification despite global refresh failure, authenticated GET only, blocked/missing/invalid/denied/offline checks, unchanged renewal guard, session change and deadline.');
}finally{await b.close()}})().catch(e=>{console.error(e);process.exit(1)});
