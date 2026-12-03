/* Restore credentials before later split-panel modules issue startup reads.
   UI restoration still waits for DOMContentLoaded; the server validates tokens. */
(function(){
'use strict';
if(typeof npReadAdminSession!=='function'||typeof SESSION==='undefined'||window.NP_ADMIN_SESSION_BOOT_RELEASE)return;
window.NP_ADMIN_SESSION_BOOT_RELEASE='2026-12-03-keep-module';
// This hosted script is parser-blocking and precedes the staff module. Its
// eager catalog read used to capture empty Authorization before the UI boot.
if(document.readyState==='loading'&&!SESSION.admin&&!SESSION.token){
 const saved=npReadAdminSession();
 if(saved?.admin&&saved?.token){SESSION.admin=saved.admin;SESSION.token=saved.token;}
}
// Tab-local workspace location, scoped to the signed-in staff identity.
const locationKey='nairapips_admin_workspace_location';
const identity=()=>String(SESSION.admin?.id||SESSION.admin?.username||'');
function remember(){
 if(!SESSION.admin||!SESSION.token||!identity())return;
 try{sessionStorage.setItem(locationKey,JSON.stringify({admin_id:identity(),module:SESSION.currentMod||'overview'}));}catch(_){}
}
try{
 const saved=JSON.parse(sessionStorage.getItem(locationKey)||'null');
 if(SESSION.admin&&SESSION.token&&saved?.admin_id===identity()&&/^[a-z][a-zA-Z0-9]{0,63}$/.test(saved.module||''))SESSION.currentMod=saved.module;
}catch(_){}
if(typeof setMod==='function'){
 const core=setMod;window.setMod=function(){const result=core.apply(this,arguments);remember();return result;};
}
if(typeof npClearAdminSession==='function'){
 const clear=npClearAdminSession;window.npClearAdminSession=function(){try{sessionStorage.removeItem(locationKey);}catch(_){}return clear.apply(this,arguments);};
}
window.addEventListener('pagehide',remember);
})();
