'use strict';
const test=require('node:test');const assert=require('node:assert/strict');
const {rowView,csv,boundary,queryParts}=require('../lib/workshop_activity_queries');
test('audit rows show just the changed value and keep cancellation before only',()=>{
 const r=rowView({kind:'deduction_change',before_json:'{"reason":"same","amount":10}',after_json:'{"reason":"same","amount":15}'});
 assert.equal(r.before,'المبلغ: 10');assert.equal(r.after,'المبلغ: 15');
 const removed=rowView({kind:'deduction_remove',before_json:'{"amount":15}',after_json:null});assert.equal(removed.before,'المبلغ: 15');assert.equal(removed.after,'');
});
test('Cairo day boundaries preserve date filtering even outside UTC day',()=>{
 assert.equal(boundary('2026-12-18'),'2026-12-17T22:00:00.000Z');
 assert.equal(boundary('2026-12-18',true),'2026-12-18T22:00:00.000Z');
 assert.throws(()=>queryParts({from:'2026-02-31'}));
 assert.throws(()=>queryParts({from:'2026-12-19',to:'2026-12-18'}));
 assert.doesNotThrow(()=>queryParts({worker:'1',kind:'deduction_remove',q:'خصم'}));
});
test('CSV treats user strings as fields rather than spreadsheet formulas',()=>{
 const out=csv([{kind:'deduction_add',worker_name:'=12345',reason:'قال "تمام"',amount:-3}]);
 assert.ok(out.startsWith('\ufeff'));assert.match(out, /"'=12345"/);assert.match(out,/قال ""تمام""/);assert.match(out,/"-3"/);
});
