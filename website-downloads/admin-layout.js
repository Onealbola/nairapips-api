/* Admin layout and legacy rendering compatibility, delivered with the hosted workspace. */
(function(){
'use strict';
if(typeof renderPurchases!=='function'||window.NP_ADMIN_PURCHASE_LAYOUT)return;
window.NP_ADMIN_PURCHASE_LAYOUT='2026-11-30';
window.NP_ADMIN_LAYOUT_RELEASE='2026-11-30-all-modules';
// Accept both legacy modal(html) calls and modules using modal(title, html).
if(typeof window.showModal==='function'){
 const original=window.showModal;window.showModal=function(title,html){if(typeof title==='string'&&typeof html==='string'){const heading=document.createElement('h2');heading.textContent=title;return original.call(this,heading.outerHTML+html)}return original.apply(this,arguments)};
}
// Older cPanel template renderers base64-encode JSON with a Latin-1-only API.
// Escape JSON's non-ASCII characters only inside these synchronous renderers;
// their existing JSON.parse(atob(...)) handlers then restore the exact text.
for(const name of ['renderOfferStrategies','openAutoTriggerModal']){
 const core=window[name];if(typeof core!=='function')continue;
 window[name]=function(...args){const previous=window.btoa;window.btoa=value=>previous(String(value).replace(/[\u0080-\uffff]/g,char=>'\\u'+char.charCodeAt(0).toString(16).padStart(4,'0')));try{return core.apply(this,args)}finally{window.btoa=previous}};
}
const style=document.createElement('style');style.id='np-admin-purchase-layout';
style.textContent=`
@media(max-width:600px){.modal-card .grid{grid-template-columns:minmax(0,1fr)!important}.modal-card .grid>*{min-width:0;max-width:100%}.modal-card .grid>[style*="grid-column"]{grid-column:1 / -1!important}.modal-card .flex{flex-wrap:wrap}}

#content .np-admin-ledger-scroll,.modal-card .np-admin-ledger-scroll{display:block;width:100%;min-width:0;max-width:100%;overflow-x:auto;overscroll-behavior-x:contain;-webkit-overflow-scrolling:touch}
#content table.np-admin-ledger:not(.np-purchase-table),.modal-card table.np-admin-ledger{width:var(--np-ledger-width)!important;min-width:var(--np-ledger-width)!important;max-width:none!important;table-layout:fixed!important;overflow-wrap:normal!important;word-break:normal!important}
#content .np-admin-ledger th,.modal-card .np-admin-ledger th{white-space:nowrap!important;word-break:normal!important;overflow-wrap:normal!important}
#content .np-admin-ledger td,.modal-card .np-admin-ledger td{vertical-align:top!important;word-break:normal!important;overflow-wrap:normal!important}
#content .np-admin-ledger .np-ledger-atomic,.modal-card .np-admin-ledger .np-ledger-atomic{white-space:nowrap!important;overflow-wrap:normal!important;word-break:normal!important;font-variant-numeric:tabular-nums}
#content .np-admin-ledger .np-ledger-text,.modal-card .np-admin-ledger .np-ledger-text{white-space:normal!important;overflow-wrap:anywhere!important;word-break:normal!important}
#content .np-admin-ledger .tag,.modal-card .np-admin-ledger .tag{display:inline-block;white-space:nowrap!important;overflow-wrap:normal!important;word-break:normal!important;max-width:none!important}
#content .np-admin-ledger .btn,.modal-card .np-admin-ledger .btn{white-space:nowrap!important;overflow-wrap:normal!important;word-break:normal!important;min-height:44px!important;line-height:1.35!important}
#content .np-admin-ledger .row-actions,.modal-card .np-admin-ledger .row-actions{display:flex!important;flex-wrap:wrap!important;align-items:flex-start;gap:8px!important;word-break:normal!important;overflow-wrap:normal!important}

#content .np-purchase-scroll{display:block;width:100%;min-width:0;max-width:100%;overflow-x:auto;overscroll-behavior-x:contain;-webkit-overflow-scrolling:touch}
#content .np-purchase-scroll>table.np-purchase-table{width:1840px!important;min-width:1840px!important;max-width:none!important;table-layout:auto!important}
#content table.np-purchase-table th{white-space:nowrap!important;overflow-wrap:normal!important;word-break:normal!important}
#content table.np-purchase-table th,#content table.np-purchase-table td{vertical-align:top!important;padding:12px!important}
#content table.np-purchase-table td:first-child{min-width:210px}
#content table.np-purchase-table td:nth-child(2){min-width:190px}
#content table.np-purchase-table td:nth-child(3),#content table.np-purchase-table td:nth-child(4){min-width:110px;white-space:nowrap!important;overflow-wrap:normal!important}
#content table.np-purchase-table td:nth-child(5){min-width:70px}
#content table.np-purchase-table td:nth-child(6){min-width:125px}
#content table.np-purchase-table td:nth-child(7){min-width:145px}
#content table.np-purchase-table td:nth-child(8){min-width:110px}
#content table.np-purchase-table td:nth-child(9){min-width:115px;white-space:nowrap!important;overflow-wrap:normal!important}
#content table.np-purchase-table td:nth-child(10),#content table.np-purchase-table td:nth-child(11){min-width:130px;white-space:nowrap!important;overflow-wrap:normal!important;word-break:normal!important}
#content table.np-purchase-table td:last-child{min-width:240px}
#content table.np-purchase-table .row-actions{display:flex!important;flex-direction:column;align-items:stretch;gap:8px;min-width:216px!important;width:216px!important;max-width:none!important}
#content table.np-purchase-table .btn{white-space:nowrap!important;overflow-wrap:normal!important;word-break:normal!important;min-height:44px!important;line-height:1.35!important}
#content table.np-purchase-table .row-actions .btn{width:100%;max-width:100%;height:auto!important}
`;
document.head.appendChild(style);
let frame=0;
function columnSpec(label){
 const h=label.toLowerCase(),text=/trader|customer|member|assigned to|email|contact|name|description|message|reason|note|details|comment|address/.test(h);
 let width=140;
 if(/action|control|manage/.test(h))width=250;
 else if(/safety|authentication/.test(h))width=240;
 else if(/description|message|reason|note|details|comment/.test(h))width=280;
 else if(text)width=220;
 else if(/date|time|created|updated|approved|paid at|requested/.test(h))width=190;
 else if(/server/.test(h))width=180;
 else if(/plan/.test(h))width=180;
 else if(/status|pool|phase|stage|type|category/.test(h))width=155;
 else if(/(^id$|reference|identifier)/.test(h))width=290;
 width=Math.max(width,Math.min(340,label.length*7+28));
 return {width,text};
}
function enhance(){
 frame=0;
 document.querySelectorAll('#content table,.modal-card table').forEach(table=>{
  const row=Array.from(table.tHead?.rows||[]).at(-1);if(!row||row.cells.length<3||Array.from(row.cells).some(cell=>cell.colSpan!==1))return;
  const headings=Array.from(row.cells).map(cell=>cell.textContent.trim().toLowerCase()),wrap=table.parentElement;
  const purchase=headings.length===12&&headings[0]==='trader'&&headings.includes('proof')&&headings.includes('transaction date')&&headings.at(-1)==='actions';
  if(purchase){table.classList.add('np-purchase-table');wrap.classList.add('np-purchase-scroll')}
  table.classList.add('np-admin-ledger');wrap.classList.add('np-admin-ledger-scroll');wrap.tabIndex=0;wrap.setAttribute('role','region');wrap.setAttribute('aria-label',(purchase?'Purchase records':'Records')+' — swipe horizontally to see all columns');
  // Size complete columns, rather than squeezing every table into the same 560px.
  const specs=headings.map(columnSpec);
  Array.from(table.tBodies).flatMap(body=>Array.from(body.rows)).forEach(bodyRow=>{
   if(bodyRow.cells.length!==specs.length)return;
   Array.from(bodyRow.cells).forEach((cell,index)=>{
    const spec=specs[index];cell.classList.toggle('np-ledger-text',spec.text);cell.classList.toggle('np-ledger-atomic',!spec.text);
    for(const control of cell.querySelectorAll('.btn,.tag'))spec.width=Math.max(spec.width,Math.min(380,control.textContent.trim().length*7.5+36));
   });
  });
  const signature=specs.map(spec=>spec.width).join(',');
  let columns=table.querySelector(':scope>colgroup[data-np-ledger]');
  if(!purchase&&(!columns||columns.dataset.npLedger!==signature)){
   if(!columns){columns=document.createElement('colgroup');table.insertBefore(columns,table.firstChild)}
   columns.dataset.npLedger=signature;columns.replaceChildren(...specs.map(spec=>{const col=document.createElement('col');col.style.width=spec.width+'px';return col}));
  }
  table.style.setProperty('--np-ledger-width',specs.reduce((sum,spec)=>sum+spec.width,0)+'px');
 });
}

function schedule(){if(!frame)frame=requestAnimationFrame(enhance)}
function boot(){new MutationObserver(schedule).observe(document.body,{childList:true,subtree:true});enhance()}
if(document.body)boot();else document.addEventListener('DOMContentLoaded',boot,{once:true});
})();
