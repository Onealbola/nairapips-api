/* Presentation-only admin table corrections, delivered with the hosted workspace. */
(function(){
'use strict';
if(typeof renderPurchases!=='function'||window.NP_ADMIN_PURCHASE_LAYOUT)return;
window.NP_ADMIN_PURCHASE_LAYOUT='2026-11-30';
const style=document.createElement('style');style.id='np-admin-purchase-layout';
style.textContent=`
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
function enhance(){
 frame=0;
 document.querySelectorAll('#content table').forEach(table=>{
  const headings=Array.from(table.tHead?.rows[0]?.cells||[]).map(cell=>cell.textContent.trim().toLowerCase());
  if(headings.length!==12||headings[0]!=='trader'||!headings.includes('proof')||!headings.includes('transaction date')||headings.at(-1)!=='actions')return;
  table.classList.add('np-purchase-table');const wrap=table.parentElement;
  wrap.classList.add('np-purchase-scroll');wrap.tabIndex=0;wrap.setAttribute('role','region');wrap.setAttribute('aria-label','Purchase records — swipe horizontally to see all columns');
 });
}
function schedule(){if(!frame)frame=requestAnimationFrame(enhance)}
function boot(){new MutationObserver(schedule).observe(document.body,{childList:true,subtree:true});enhance()}
if(document.body)boot();else document.addEventListener('DOMContentLoaded',boot,{once:true});
})();
