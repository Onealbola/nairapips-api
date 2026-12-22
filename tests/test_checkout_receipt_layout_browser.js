const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
(async()=>{
 const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});
 try{
  const html=fs.readFileSync('website-downloads/trader_clean.html','utf8');
  const styles=[...html.matchAll(/<style[^>]*>([\s\S]*?)<\/style>/g)].map(m=>m[1]).join('\n');
  for(const [width,height] of [[1920,798],[1366,600],[768,800],[390,664],[320,480]]){
   const page=await browser.newPage({viewport:{width,height}});
   await page.setContent(`<style>${styles}</style><div class="modal-bg"><div class="modal-card"><button style="position:absolute;right:12px;top:12px">×</button><h2>More Room</h2><div id="pur-price-status"></div><select id="pur-cycles"><option>Standard</option></select><div style="height:500px">Verified package summary</div><div><div>PAY TO</div></div><label>Promo code<input id="pur-promo"></label><div class="field-label">Upload Payment Proof (image or PDF)</div><input type="file" id="pur-file" disabled accept="image/*,.pdf"><button id="pur-submit" disabled>Submit Purchase</button></div></div>`);
   await page.evaluate(()=>{
    window.API='https://fixture.invalid';window.NP_BUYER_CHECKOUT_SEQ=1;window.NP_BUYER_CHECKOUT={element:document.getElementById('pur-cycles')};window.npBuyerLoad=()=>{};
    window.SESSION={paymentAccounts:[1,2,3].map(i=>({bank_name:'Bank '+i,account_name:'Receiver',account_number:'000000000'+i}))};
    window.npBuyerRender=()=>{NP_BUYER_CHECKOUT.ready=true;document.getElementById('pur-file').disabled=false;document.getElementById('pur-submit').disabled=false};
    window.safeFetchJson=async()=>({success:true,data:{id:'plan'}});
   });
   await page.addScriptTag({content:fs.readFileSync('website-downloads/checkout-terms.js','utf8')});
   await page.evaluate(()=>npBuyerLoad('plan',1));
   for(const selector of ['#pur-file','#pur-submit']){
    assert(await page.locator(selector).evaluate(el=>{const r=el.getBoundingClientRect();return r.top>=0&&r.bottom<=innerHeight&&r.left>=0&&r.right<=innerWidth}),selector+' clipped '+width+'x'+height);
   }
   await page.locator('#pur-file').setInputFiles({name:'receipt.png',mimeType:'image/png',buffer:Buffer.from('fixture')});
   assert.equal(await page.locator('#pur-file').evaluate(el=>el.files[0].name),'receipt.png');
   await page.evaluate(()=>document.querySelector('.np-checkout-details').scrollTop=10000);
   assert(await page.locator('#pur-promo').evaluate(el=>{const r=el.getBoundingClientRect(),p=document.querySelector('.np-checkout-details').getBoundingClientRect();return r.top>=p.top&&r.bottom<=p.bottom}),'Promo inaccessible');
   await page.evaluate(()=>npBuyerLoad('plan',1));assert.equal(await page.locator('.np-checkout-receipt').count(),1);
   await page.evaluate(()=>{safeFetchJson=async()=>{throw Error('Unavailable')};return npBuyerLoad('plan',1)});
   assert(await page.locator('#pur-file').isDisabled());assert(await page.locator('#pur-submit').isDisabled());
   if(width===1366)await page.screenshot({path:'/tmp/checkout-receipt-fixed.png'});
   await page.close();
  }
  console.log('PASS: receipt selection and submit visible at five desktop/tablet/mobile sizes; terms/promo scroll; verification failure remains blocked.');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exit(1)});
