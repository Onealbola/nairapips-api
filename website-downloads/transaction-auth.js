/* Attach the existing signed-in session only to this API's customer transactions. */
(function(){
 'use strict';
 if(window.npTransactionAuthInstalled)return;
 window.npTransactionAuthInstalled=true;
 const previous=window.fetch;
 const paths=new Set(['/create_challenge_purchase','/create_payout','/trader/package_checkout','/np2_referral/payout_request','/request_affiliate_payout']);
 window.fetch=function(input,options){
  let url;try{url=new URL(typeof input==='string'?input:input.url,location.href);}catch(_){return previous.call(this,input,options);}
  const method=String(options?.method||input?.method||'GET').toUpperCase();
  if(url.origin==='https://nairapips-api.onrender.com'&&paths.has(url.pathname)&&method==='POST'){
   let token='';
   try{token=(typeof SESSION!=='undefined'&&SESSION.auth_token)||sessionStorage.getItem('nairapips_trader_auth_token')||localStorage.getItem('nairapips_trader_auth_token')||'';}catch(_){}
   const headers=new Headers(options?.headers||input?.headers||{});
   if(token&&!headers.has('Authorization'))headers.set('Authorization','Bearer '+token);
   options=Object.assign({},options,{headers});
  }
  return previous.call(this,input,options);
 };
})();
