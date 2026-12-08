/* Request canonical bootstrap records once instead of duplicated legacy aliases. */
(function(){
'use strict';
if(window.NP_ADMIN_TRANSFER||typeof api!=='function')return;
window.NP_ADMIN_TRANSFER='2026-12-08';
const core=api;
window.api=function(path,...args){
 if(/^\/admin_bootstrap(?:\?|$)/.test(String(path))&&!/[?&]compact=/.test(path))path+=(String(path).includes('?')?'&':'?')+'compact=1';
 return core.call(this,path,...args);
};
})();
