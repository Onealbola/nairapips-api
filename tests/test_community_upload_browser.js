const {chromium}=require('playwright'),fs=require('fs'),assert=require('assert');
const {execFileSync}=require('child_process');
const image=execFileSync('/workspace/.venvs/nairapips-api/bin/python',['-c',"import io,sys;from PIL import Image;b=io.BytesIO();Image.new('RGB',(40,30),'gold').save(b,'PNG');sys.stdout.buffer.write(b.getvalue())"]);
const largeImage=execFileSync('/workspace/.venvs/nairapips-api/bin/python',['-c',"import io,sys;from PIL import Image;b=io.BytesIO();Image.effect_noise((3200,2400),70).convert('RGB').save(b,'JPEG',quality=92);sys.stdout.buffer.write(b.getvalue())"],{maxBuffer:16*1024*1024});
(async()=>{const browser=await chromium.launch({executablePath:'/usr/bin/chromium',headless:true,args:['--no-sandbox']});try{
 const page=await browser.newPage({viewport:{width:390,height:844}}),errors=[];page.on('pageerror',e=>errors.push(e.message));
 const lounge={id:'10000000-0000-4000-8000-000000000001',slug:'lounge',name:'Trader Lounge',description:'Chat and share.',kind:'public',locked:false,attachments_enabled:true,slow_seconds:0};
 const announcements={...lounge,id:'10000000-0000-4000-8000-000000000002',slug:'announcements',name:'Official Announcements',kind:'announcement'};
 let uploads=0,sends=0,uploadRelease,rejectUpload=false;const slowUpload=new Promise(r=>uploadRelease=r);const files=[];
 await page.addInitScript(()=>{window.uploadTimeouts=[];const nativeTimeout=AbortSignal.timeout.bind(AbortSignal);AbortSignal.timeout=ms=>{window.uploadTimeouts.push(ms);return nativeTimeout(ms)};window.supabase={createClient:()=>({removeAllChannels:()=>{},channel:()=>({on(){return this},subscribe(){return this}})})}});
 await page.route('**/*',async r=>{const req=r.request(),u=new URL(req.url());
  if(u.hostname==='upload.fixture.invalid')return r.fulfill({contentType:'text/html',body:fs.readFileSync('website-downloads/trader_clean.html','utf8')});
  if(u.pathname==='/public/trader-catalogue.js')return r.fulfill({contentType:'application/javascript',body:fs.readFileSync('website-downloads/community.js','utf8')});
  if(u.pathname.startsWith('/community/'))assert.equal(req.headers().authorization,'Bearer trader-fixture');
  if(u.pathname==='/community/bootstrap')return r.fulfill({contentType:'application/json',body:JSON.stringify({success:true,data:{actor:{subject:'trader:fixture',name:'Trader',staff:false,write:true,manage:false},member:{rules_version:1},rooms:[announcements,lounge],online:1,realtime:{url:'https://db.invalid',key:'fixture'}}})});
  if(u.pathname==='/community/history')return r.fulfill({contentType:'application/json',body:JSON.stringify({success:true,data:{room:u.searchParams.get('room_id')===lounge.id?lounge:announcements,messages:[],pins:[],typing:[]}})});
  if(u.pathname==='/community/upload'){
   if(rejectUpload)return r.fulfill({status:400,contentType:'application/json',body:JSON.stringify({success:false,error:'Choose a JPG, PNG or WebP photo'})});
   if(req.postDataBuffer().includes(Buffer.from('slow-photo.webp'))){
    const body=req.postDataBuffer();assert(body.length<largeImage.length/2,'Compress gallery photos before transfer');const offset=body.indexOf(Buffer.from('RIFF'));assert(offset>0);const webp=body.subarray(offset,offset+8+body.readUInt32LE(offset+4));const dimensions=execFileSync('/workspace/.venvs/nairapips-api/bin/python',['-c',"import io,sys;from PIL import Image;im=Image.open(io.BytesIO(sys.stdin.buffer.read()));print(im.width,im.height)"],{input:webp}).toString().trim();assert.equal(dimensions,'1600 1200');await new Promise(resolve=>setTimeout(resolve,19000));return r.fulfill({contentType:'application/json',body:JSON.stringify({success:true,data:{id:'30000000-0000-4000-8000-000000000099',name:'slow-photo.webp',mime:'image/webp',bytes:webp.length}})});
   }
   uploads++;assert(req.headers()['content-type'].startsWith('multipart/form-data; boundary='));const body=req.postDataBuffer();assert(body.includes(Buffer.from(lounge.id)));assert(body.includes(Buffer.from('proof.png')));assert(body.includes(image));
   await slowUpload;files.push({id:'30000000-0000-4000-8000-000000000001',name:'proof.webp',mime:'image/webp',bytes:100});return r.fulfill({contentType:'application/json',body:JSON.stringify({success:true,data:files[0]})});
  }
  if(u.pathname==='/community/action'){
   const data=req.postDataJSON();if(data.action==='send'){sends++;assert.deepEqual(data.files,[files[0].id]);assert.equal(data.room_id,lounge.id)}
   return r.fulfill({contentType:'application/json',body:JSON.stringify({success:true,data:{online:1}})});
  }
  return r.fulfill({contentType:req.resourceType()==='script'?'application/javascript':'application/json',body:req.resourceType()==='script'?'':'{"success":false,"data":[]}'});
 });
 await page.goto('https://upload.fixture.invalid/',{waitUntil:'domcontentloaded'});await page.waitForFunction(()=>window.NP_COMMUNITY_RELEASE);
 await page.evaluate(()=>{renderLoginForm=()=>{};startPolling=()=>{};loadAll=async()=>{};SESSION.auth_token='trader-fixture';delete SESSION.token;SESSION.trader={id:'fixture',name:'Trader'};SESSION.data={trader:SESSION.trader};SESSION.allAccounts=[];renderApp=()=>document.getElementById('root').innerHTML='<div class="app">'+renderSidebar()+renderMain()+'</div>';setTab('community')});
 await page.waitForSelector('.nc-stream');assert.equal(await page.locator('.nc-heading h2').innerText(),'Trader Lounge','Announcements must not be the default trader room');
 // A native phone chooser remains open while a background refresh repaints the page.
 await page.evaluate(id=>npCommunity.switchRoom(id),lounge.id);const chooserEvent=page.waitForEvent('filechooser');await page.locator('[data-nc="photo"]').click();const chooser=await chooserEvent;
 assert.equal(await chooser.element().getAttribute('accept'),'image/*');await page.evaluate(()=>renderApp());await page.waitForSelector('.nc-compose');const connected=await chooser.element().evaluate(el=>el.isConnected);assert(connected,'File input must survive dashboard refresh while chooser is open');
 await chooser.setFiles({name:'proof.png',mimeType:'image/png',buffer:image});await page.waitForFunction(()=>document.querySelector('.nc-status').textContent.includes('Uploading'));
 assert(await page.locator('[data-nc="send"]').isDisabled(),'Do not send before the image finishes uploading');await page.evaluate(()=>renderApp());await page.waitForSelector('.nc-compose');assert(await page.locator('[data-nc="send"]').isDisabled());
 uploadRelease();await page.waitForFunction(()=>document.querySelector('.nc-draft').textContent.includes('proof.webp'));await page.waitForSelector('img[alt="Selected photo preview"]');assert.equal(uploads,1);assert(await page.locator('[data-nc="send"]').isEnabled());await page.locator('[data-nc="send"]').click();await page.waitForFunction(()=>!document.querySelector('.nc-draft').textContent.includes('proof.webp'));assert.equal(sends,1);
 rejectUpload=true;const failedChooser=page.waitForEvent('filechooser');await page.locator('[data-nc="photo"]').click();await (await failedChooser).setFiles({name:'proof.png',mimeType:'image/png',buffer:image});await page.waitForSelector('.nc-draft [role="alert"]');await page.locator('[data-nc="refresh"]').click();await page.waitForSelector('.nc-draft [role="alert"]');assert((await page.locator('.nc-draft').innerText()).includes('Choose a JPG'));assert.equal(sends,1,'A failed upload must never post a message');
 rejectUpload=false;await page.locator('[data-nc="retry-upload"]').click();await page.waitForFunction(()=>!document.querySelector('.nc-draft [role="alert"]')&&document.querySelector('.nc-draft').textContent.includes('proof.webp'));assert.equal(uploads,2,'Manual retry uses the retained photo');
 const largeChooser=page.waitForEvent('filechooser');await page.locator('[data-nc="photo"]').click();await (await largeChooser).setFiles({name:'slow-photo.jpg',mimeType:'image/jpeg',buffer:largeImage});await page.waitForFunction(()=>document.querySelector('.nc-draft').textContent.includes('slow-photo.webp'),{},{timeout:30000});assert(await page.evaluate(()=>window.uploadTimeouts.includes(90000)),'Uploads need their own mobile transfer deadline');assert.equal(sends,1,'Uploading never automatically posts a message');
 await page.evaluate(id=>npCommunity.switchRoom(id),announcements.id);await page.waitForSelector('[data-nc="lounge"]');assert(await page.locator('[data-nc="attach"]').isDisabled());await page.locator('[data-nc="lounge"]').click();await page.waitForFunction(()=>document.querySelector('.nc-heading h2').textContent==='Trader Lounge');assert(await page.locator('[data-nc="attach"]').isEnabled());
 assert.deepEqual(errors,[]);console.log('PASS: actual trader file chooser, real multipart image, redraw survival, upload/send coordination and read-only room explanation, compression, 19-second upload and manual retry.');
 }finally{await browser.close()}})().catch(e=>{console.error(e);process.exit(1)});
