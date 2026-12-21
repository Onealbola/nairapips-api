const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const calls=[],messages=[],buttons=[];
const context={SESSION:{purchases:[{id:'held',status:'security_hold'},{id:'payment-held',payment_status:'security_hold'},{id:'pending',status:'pending_review'}]},
 document:{querySelectorAll:()=>buttons,createElement:()=>({})},toast:(...args)=>messages.push(args),
 renderPurchases:()=>calls.push('render')};
context.window=context;context.approveAndAssign=(id)=>calls.push('approve:'+id);context.repairApprovedPurchaseAssignmentV146=(id)=>calls.push('repair:'+id);
const button=id=>({getAttribute:()=>`approveAndAssign(${JSON.stringify(id)}, "Plan", 1500000)`,replaceWith(label){this.replaced=label}});
buttons.push(button('held'),button('pending'));
vm.createContext(context);vm.runInContext(fs.readFileSync('website-downloads/purchase-security-hold.js','utf8'),context);
assert.equal(buttons[0].replaced.textContent,'SECURITY REVIEW · ASSIGNMENT BLOCKED');assert.equal(buttons[1].replaced,undefined);
context.approveAndAssign('held');context.repairApprovedPurchaseAssignmentV146('payment-held');assert.equal(calls.length,0);assert.equal(messages.length,2);
context.approveAndAssign('pending');context.repairApprovedPurchaseAssignmentV146('pending');assert.deepEqual(calls,['approve:pending','repair:pending']);
context.renderPurchases();assert.equal(calls.at(-1),'render');
console.log('Held purchase display and actions: passed');
