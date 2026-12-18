'use strict';
const test=require('node:test');const assert=require('node:assert/strict');
const {calculateWeek,weekOf}=require('../lib/workshop_books');
test('20,000 pieces at 1 EGP with 10,000 EGP wages yield 0.50 EGP unit cost and 10,000 EGP difference',()=>{
  const x=calculateWeek([{item_name:'شنط',qty:20000,mfg_total:20000,unit_cost:null}],10000);
  assert.deepEqual([x.qty,x.wages,x.avg_unit_cost,x.cost,x.profit],[20000,10000,.5,10000,10000]);
});
test('Average allocates all wage cents; manual costs are local to their item',()=>{
  const a=calculateWeek([{item_name:'A',qty:1,mfg_total:2,unit_cost:null},{item_name:'B',qty:1,mfg_total:2,unit_cost:null},{item_name:'C',qty:1,mfg_total:2,unit_cost:null}],1);
  assert.equal(a.cost,1);assert.equal(a.profit,5);
  const b=calculateWeek([{item_name:'A',qty:100,mfg_total:100,unit_cost:null},{item_name:'B',qty:100,mfg_total:200,unit_cost:.7,order_id:7}],100);
  assert.equal(b.avg_unit_cost,.5);assert.equal(b.cost,120);assert.equal(b.profit,180);assert.equal(b.orders[0].workshop_cost,70);
});
test('No output cannot invent unit cost or profit; week uses the configured start',()=>{
  assert.equal(calculateWeek([],500).profit,null);assert.equal(calculateWeek([],500).avg_unit_cost,null);
  assert.deepEqual(weekOf('2026-12-04','السبت'),{from:'2026-11-28',to:'2026-12-04'});
});
