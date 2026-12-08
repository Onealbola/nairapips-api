const fs=require('fs'),vm=require('vm'),assert=require('assert');
const calls=[],answer=Promise.resolve({success:true});const context={window:{},api:function(...args){calls.push(args);return answer}};context.window=context;
vm.createContext(context);vm.runInContext(fs.readFileSync('website-downloads/admin-transfer.js','utf8'),context);
const opts={method:'GET',headers:{Authorization:'Bearer fixture'}};
assert.strictEqual(context.api('/admin_bootstrap',opts),answer);assert.deepEqual(calls[0],['/admin_bootstrap?compact=1',opts]);
context.api('/admin_bootstrap?fresh=1');assert.equal(calls[1][0],'/admin_bootstrap?fresh=1&compact=1');
context.api('/update_affiliate_payout_request','POST',{id:'fixture'});assert.deepEqual(calls[2],['/update_affiliate_payout_request','POST',{id:'fixture'}]);
context.api('/admin_bootstrap?compact=1');assert.equal(calls[3][0],'/admin_bootstrap?compact=1');
console.log('PASS: compact startup preserves authenticated API options and does not modify other routes.');
