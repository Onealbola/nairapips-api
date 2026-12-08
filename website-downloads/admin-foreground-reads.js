/* Visible financial screens must not wait in the legacy background read queue. */
(function(){
'use strict';
if(window.NP_ADMIN_FOREGROUND_READS||typeof api!=='function')return;
window.NP_ADMIN_FOREGROUND_READS='2026-12-08';
const core=api,flights=new Map();
window.api=function(path,method,body){
 const options=typeof method==='object'?method:{method:method||'GET'};
 const verb=String(options.method||'GET').toUpperCase();
 if(verb!=='GET'||!/^\/admin\/(finance_source|business_overview)(?:\?|$)/.test(String(path)))return core.call(this,path,method,body);
 const token=typeof SESSION==='object'?SESSION.token:null;
 if(!token)return Promise.reject(Error('Admin authentication is required. Please sign in again.'));
 const key=token+'|'+String(path).replace(/([?&])nonce=[^&]*&?/,'$1');
 if(flights.has(key))return flights.get(key);
 const controller=new AbortController();let timer;
 const abort=()=>controller.abort();if(options.signal){if(options.signal.aborted)abort();else options.signal.addEventListener('abort',abort,{once:true});}
 const work=(async()=>{
  const response=await fetch(API_URL+path,{method:'GET',headers:{'Content-Type':'application/json',Authorization:'Bearer '+token},cache:'no-store',signal:controller.signal});
  const result=await response.json();
  if(typeof SESSION!=='object'||SESSION.token!==token)throw Error('Admin session changed. Refresh this screen.');
  if(!response.ok||result.success===false){
   const message=result.error||result.message||'Financial records are temporarily unavailable.';
   if(response.status===401&&/admin authentication|admin token|admin bearer/i.test(message)){
    if(typeof npClearAdminSession==='function')npClearAdminSession();SESSION.admin=null;SESSION.token=null;
    if(typeof renderLoginForm==='function')renderLoginForm();
   }
   throw Error(message);
  }
  return result;
 })();
 const deadline=new Promise((_,reject)=>{timer=setTimeout(()=>{controller.abort();reject(Error('The financial-records connection timed out. Please try again.'));},18000)});
 const result=Promise.race([work,deadline]).finally(()=>{clearTimeout(timer);if(options.signal)options.signal.removeEventListener('abort',abort);if(flights.get(key)===result)flights.delete(key);});
 flights.set(key,result);return result;
};
})();
