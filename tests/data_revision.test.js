'use strict';
const test=require('node:test');const assert=require('node:assert/strict');
const {topicsForChange,dataRevision}=require('../lib/data_revision');

test('الاسترجاع والتصفير والحذف الجماعي بيزوّدوا كل عدادات الإصدار',()=>{
  const topics=['all','workshop','orders','money','stock','customers','settings','traders','activity'];
  for(const path of ['/import-backup','/reset-system','/system-resync-all','/set-bags-min-all','/bulk-delete-orders']){
    const got=topicsForChange(path);
    assert.deepEqual(got.slice().sort(),topics.slice().sort(),'مسار '+path);
  }
});

test('التعديل العادي بيزوّد عدّاد قسمه بس',()=>{
  assert.deepEqual(topicsForChange('/system-setting'),['settings','activity']);
  assert.deepEqual(topicsForChange('/delete-order/12'),['orders','money','stock','customers','traders','activity']);
  assert.deepEqual(topicsForChange('/login'),[]);
});

test('markAll بيزوّد كل العدادات',()=>{
  const rev=dataRevision();
  const before=rev.snapshot();
  rev.markAll();
  const after=rev.snapshot();
  for(const key of Object.keys(before.topics)) assert.equal(after.topics[key],before.topics[key]+1,key);
});
