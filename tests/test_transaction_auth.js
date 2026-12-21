const assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
let calls=[];
const context={URL,Headers,location:{href:'https://nairapips.com/dashboard/'},sessionStorage:{getItem:()=> 'existing-session'},localStorage:{getItem:()=>null},window:{fetch:(...args)=>{calls.push(args);return Promise.resolve('ok')}}};
vm.createContext(context);vm.runInContext(fs.readFileSync('website-downloads/transaction-auth.js','utf8'),context);
(async()=>{
 const send=(url,options)=>context.window.fetch(url,options);
 await send('https://nairapips-api.onrender.com/create_challenge_purchase',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'});
 assert.equal(calls.at(-1)[1].headers.get('Authorization'),'Bearer existing-session');
 assert.equal(calls.at(-1)[1].headers.get('Content-Type'),'application/json');
 assert.equal(calls.at(-1)[1].body,'{}');
 await send('https://nairapips-api.onrender.com/create_payout',{method:'POST',headers:{Authorization:'Bearer supplied'}});
 assert.equal(calls.at(-1)[1].headers.get('Authorization'),'Bearer supplied');
 for(const url of ['https://unrelated.example/create_payout','https://nairapips-api.onrender.com/public_plan_snapshot']){
  const options={method:'POST'};await send(url,options);assert.equal(calls.at(-1)[1],options);
 }
 const request={url:'https://nairapips-api.onrender.com/create_payout',method:'POST',headers:new Headers({'X-Test':'preserved'})};
 await send(request);assert.equal(calls.at(-1)[1].headers.get('X-Test'),'preserved');
 console.log('transaction session transport: passed');
})().catch(e=>{console.error(e);process.exitCode=1});
