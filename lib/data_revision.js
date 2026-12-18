'use strict';

const { randomBytes } = require('node:crypto');
const REVISION_TOPICS = ['all', 'workshop', 'orders', 'money', 'stock', 'customers', 'settings', 'traders', 'activity'];
const ignored = /^\/(?:login|logout|set-theme|session(?:-[^/?]+)?|auth(?:\/[^/?]+)?|backup-db(?:-file)?|system-backup-now|system-health-repair-dry-run|trader\/(?:price|quote))(?:$|[/?])/;

// أي تغيير جذري بيمس كل حاجة: استرجاع نسخة احتياطية، تصفير، حذف/تعديل جماعي.
const wholesale = /^\/(?:import-backup|restore-backup|reset-system|reset-data|system-reset|factory-reset|wipe-data|purge-data)(?:$|[/?])|-all(?:$|[/?])|\/bulk(?:-|\/|$)/;

function topicsForChange(pathname) {
  const path = String(pathname || '').toLowerCase().replace(/_/g, '-');
  if (ignored.test(path) || path === '/production-plan' || /^\/order-paper-plan\/[^/]+\/custom-split$/.test(path)) return [];
  if (wholesale.test(path)) return REVISION_TOPICS.slice();
  if (/workshop/.test(path)) return ['workshop', 'activity'];
  if (/trader|murabaha/.test(path)) return ['traders', 'orders', 'money', 'customers', 'activity'];
  if (/order|bosta|store-sync/.test(path)) return ['orders', 'money', 'stock', 'customers', 'traders', 'activity'];
  if (/purchase|supplier/.test(path)) return ['money', 'stock', 'activity'];
  if (/paper|bag|handle|inventory|cutting|production/.test(path)) return ['stock', 'orders', 'money', 'activity'];
  if (/customer/.test(path)) return ['customers', 'orders', 'activity'];
  if (/expense|cash|debt|receiv|capital|partner|asset/.test(path)) return ['money', 'activity'];
  if (path === '/change-my-password') return ['activity'];
  if (/user|setting|catalog/.test(path)) return ['settings', 'activity'];
  return ['all'];
}

function dataRevision() {
  const instance = randomBytes(8).toString('hex');
  const topics = Object.fromEntries(REVISION_TOPICS.map(key => [key, 0]));
  function mark(path) {
    for (const key of topicsForChange(path)) topics[key]++;
  }
  function markAll() {
    for (const key of REVISION_TOPICS) topics[key]++;
  }
  function snapshot(allowed = REVISION_TOPICS) {
    return { instance, topics: Object.fromEntries(allowed.filter(key => Object.hasOwn(topics,key)).map(key => [key,topics[key]])) };
  }
  return { mark, markAll, snapshot };
}
module.exports = { dataRevision, topicsForChange };
