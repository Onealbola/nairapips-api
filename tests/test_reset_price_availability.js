const fs=require('fs'),vm=require('vm'),assert=require('assert');
(async()=>{
let mode='disabled',calls=0,paints=0,message='';
const ctx={URL,location:{href:'https://nairapips.com/dashboard/trader_clean.html'},Date,Map,Promise,Error,setTimeout:f=>f(),SESSION:{trader:{id:'t'},auth_token:'token',currentTab:'dashboard'},renderApp:()=>paints++,npPreviousResetActions:()=>[{account_id:'a',code:'PAYMENT_REQUIRED'},{account_id:'b',code:'PAYMENT_UNDER_REVIEW'}],npPreviousResetActionForAccount:()=>({code:'PAYMENT_REQUIRED'}),safeFetchJson:async()=>{calls++;return mode==='disabled'?{success:false,error:'Reset is not available for this plan.'}:mode==='busy'?{success:false,error:'Server busy'}:{success:true,data:{price:5000}}},npResetActionButtonHtml:()=>'<button>Reset</button>',npOpenResetPayment:async()=>{},toast:m=>message=m};ctx.window=ctx;ctx.npFetchResetPriceV153=async id=>{try{const r=await ctx.safeFetchJson('https://api.test/trader/reset_price_v153?account_id='+id);return r.data.price}catch(_){return 0}};
vm.createContext(ctx);vm.runInContext(fs.readFileSync('website-downloads/reset-price-availability.js','utf8'),ctx);
assert.equal(await ctx.npFetchResetPriceV153('a'),0);assert(ctx.npResetActionButtonHtml('a').includes('disabled'));assert.equal(paints,1);assert.equal(ctx.npPreviousResetActions().length,1,'Do not offer a disabled paid reset; keep payments already under review');await ctx.npFetchResetPriceV153('a');assert.equal(calls,1,'Do not loop unavailable quotes');
await ctx.npOpenResetPayment('a');ctx.toast('Could not verify the current reset price. Please try again in a moment.');assert(message.includes('current plan settings'));
mode='available';assert.equal(await ctx.npFetchResetPriceV153('b'),5000);assert.equal(ctx.npResetActionButtonHtml('b'),'<button>Reset</button>');
mode='busy';assert.equal(await ctx.npFetchResetPriceV153('c'),0);assert(!ctx.npResetActionButtonHtml('c').includes('disabled'),'Busy is not disabled pricing');
ctx.SESSION.trader={id:'other'};assert(!ctx.npResetActionButtonHtml('a').includes('disabled'),'Do not leak availability across traders');
console.log('PASS: configured unavailability, verified prices, transient failures, no lookup loop and trader isolation.');
})().catch(e=>{console.error(e);process.exit(1)});
