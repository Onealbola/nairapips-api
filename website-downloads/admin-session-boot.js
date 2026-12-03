/* Restore credentials before later split-panel modules issue startup reads.
   UI restoration still waits for DOMContentLoaded; the server validates tokens. */
(function(){
'use strict';
if(typeof npReadAdminSession!=='function'||typeof SESSION==='undefined'||window.NP_ADMIN_SESSION_BOOT_RELEASE)return;
window.NP_ADMIN_SESSION_BOOT_RELEASE='2026-12-03';
// This hosted script is parser-blocking and precedes the staff module. Its
// eager catalog read used to capture empty Authorization before the UI boot.
if(document.readyState==='loading'&&!SESSION.admin&&!SESSION.token){
 const saved=npReadAdminSession();
 if(saved?.admin&&saved?.token){SESSION.admin=saved.admin;SESSION.token=saved.token;}
}
})();
