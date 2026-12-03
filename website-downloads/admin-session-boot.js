/* Restore credentials before later split-panel modules issue startup reads.
   UI restoration still waits for DOMContentLoaded; the server validates tokens. */
(function(){
'use strict';
if(typeof npReadAdminSession!=='function'||typeof SESSION==='undefined'||window.NP_ADMIN_SESSION_BOOT_RELEASE)return;
window.NP_ADMIN_SESSION_BOOT_RELEASE='2026-12-03-module-url';
// This hosted script is parser-blocking and precedes the staff module. Its
// eager catalog read used to capture empty Authorization before the UI boot.
if(document.readyState==='loading'&&!SESSION.admin&&!SESSION.token){
 const saved=npReadAdminSession();
 if(saved?.admin&&saved?.token){SESSION.admin=saved.admin;SESSION.token=saved.token;}
}
// Tab-local workspace location, scoped to the signed-in staff identity.
const locationKey='nairapips_admin_workspace_location';
const identity=()=>String(SESSION.admin?.id||SESSION.admin?.username||'');
function routeModule(){try{const name=new URL(location.href).searchParams.get('np_module');return /^[a-z][a-zA-Z0-9]{0,63}$/.test(name||'')?name:null;}catch(_){return null;}}
function remember(){
 if(!SESSION.admin||!SESSION.token||!identity())return;
 const module=SESSION.currentMod||'overview';
 try{sessionStorage.setItem(locationKey,JSON.stringify({admin_id:identity(),module}));}catch(_){}
 try{const url=new URL(location.href);if(url.searchParams.get('np_module')!==module){url.searchParams.set('np_module',module);history.replaceState(history.state,'',url);}}catch(_){}
}
try{
 const saved=JSON.parse(sessionStorage.getItem(locationKey)||'null');
 if(SESSION.admin&&SESSION.token&&saved?.admin_id===identity()&&/^[a-z][a-zA-Z0-9]{0,63}$/.test(saved.module||''))SESSION.currentMod=saved.module;
}catch(_){}
// A reload must carry its requested destination even if storage is unavailable.
if(SESSION.admin&&SESSION.token&&routeModule())SESSION.currentMod=routeModule();
if(typeof setMod==='function'){
 const core=setMod;window.setMod=function(){const result=core.apply(this,arguments);remember();return result;};
}
if(typeof npClearAdminSession==='function'){
 const clear=npClearAdminSession;window.npClearAdminSession=function(){try{sessionStorage.removeItem(locationKey);const url=new URL(location.href);url.searchParams.delete('np_module');history.replaceState(history.state,'',url);}catch(_){}return clear.apply(this,arguments);};
}
window.addEventListener('pagehide',remember);
})();
