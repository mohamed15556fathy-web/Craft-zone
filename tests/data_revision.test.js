'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { dataRevision, topicsForChange } = require('../lib/data_revision');

test('scheduled session traffic and quote reads never invalidate business data', () => {
  const rev = dataRevision();
  const before = rev.snapshot();
  for (const path of ['/session-ping','/session-location','/session-refresh','/set-theme','/login','/trader/price','/trader/quote']) rev.mark(path);
  assert.deepEqual(rev.snapshot(),before);
});
test('order, inventory and workshop writes invalidate dependent pages without touching unrelated topics', () => {
  const rev = dataRevision();
  rev.mark('/save-workshop-advance');
  assert.deepEqual(rev.snapshot(['workshop','money','stock','settings']).topics,{workshop:1,money:1,stock:0,settings:0});
  rev.mark('/save-order'); rev.mark('/add-paper');
  assert.deepEqual(rev.snapshot(['workshop','orders','money','stock','all']).topics,{workshop:1,orders:2,money:3,stock:2,all:0});
  assert.deepEqual(topicsForChange('/import-backup'),['all']);
});
