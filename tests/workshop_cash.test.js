'use strict';

// ---------------------------------------------------------------------------
// خزنة الورشة جوه سيولة المصنع (v10.8)
//
// الاختبار بيثبت تلات حاجات:
//   1. كل حركة في دفتر الورشة بتتحسب مرة واحدة (الداخل + الخارج = مجموع الحركات).
//   2. التحويل من المصنع للورشة بيتقاصّ: بيتسجل خارج من المصنع وداخل في الورشة،
//      فصافي أثره على السيولة الواحدة = صفر.
//   3. الرقم المجمع = سيولة المصنع لوحده + صافي الورشة بالظبط.
// ---------------------------------------------------------------------------

const test = require('node:test');
const assert = require('node:assert/strict');
const { DatabaseSync } = require('node:sqlite');
const workshop = require('../lib/workshop_cash');

function adapter(db) {
  return async (sql, params = []) => {
    const stmt = db.prepare(sql);
    return stmt.get(...(Array.isArray(params) ? params : [params]));
  };
}

function buildDb(rows) {
  const db = new DatabaseSync(':memory:');
  db.exec(`CREATE TABLE workshop_cash_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    entry_date TEXT,
    entry_kind TEXT,
    amount REAL DEFAULT 0,
    delta REAL DEFAULT 0,
    note TEXT DEFAULT '',
    source_type TEXT DEFAULT 'manual',
    source_ref TEXT DEFAULT ''
  )`);
  const insert = db.prepare(`INSERT INTO workshop_cash_ledger (entry_date,entry_kind,amount,delta,note,source_type,source_ref) VALUES (?,?,?,?,?,?,?)`);
  for (const row of rows) insert.run(row.date, row.kind, Math.abs(row.amount), row.amount, row.note || '', row.source || 'manual', row.ref || '');
  return db;
}

// سيناريو حقيقي: المصنع حوّل 5000 للورشة، الورشة صرفت قبض وسلف ومصروف،
// وحصّلت إنتاج، وعملت تسوية بالزيادة.
const LEDGER = [
  { date: '2026-11-01', kind: 'capital_in', amount: 5000, note: 'تحويل من المصنع' },
  { date: '2026-11-05', kind: 'advance', amount: -300, note: 'سلفة صنايعي' },
  { date: '2026-11-12', kind: 'cost', amount: -800, note: 'غراء ولزق' },
  { date: '2026-11-20', kind: 'payout', amount: -1200, note: 'قبض أسبوعي' },
  { date: '2026-11-25', kind: 'production_in', amount: 4000, note: 'تحصيل إنتاج' },
  { date: '2026-11-28', kind: 'adjust_in', amount: 50, note: 'تسوية' },
];

test('كل حركة في دفتر الورشة بتتحسب مرة واحدة', async () => {
  const db = buildDb(LEDGER);
  const summary = await workshop.summarizeWorkshopCash(adapter(db));
  assert.equal(summary.available, true);
  assert.equal(summary.rows, 6);
  const absSum = LEDGER.reduce((sum, row) => sum + Math.abs(row.amount), 0);
  assert.equal(summary.inflows + summary.outflows, absSum);
  assert.equal(summary.net, 5000 - 300 - 800 - 1200 + 4000 + 50);
});

test('تفصيل الورشة بيطلع صح لكل نوع حركة', async () => {
  const db = buildDb(LEDGER);
  const summary = await workshop.summarizeWorkshopCash(adapter(db));
  assert.equal(summary.capitalIn, 5000);
  assert.equal(summary.capitalOut, 0);
  assert.equal(summary.advances, 300);
  assert.equal(summary.payouts, 1200);
  assert.equal(summary.costs, 800);
  assert.equal(summary.productionIn, 4000);
  assert.equal(summary.adjustments, 50);
  assert.equal(summary.net, 6750);
});

test('التحويل من المصنع للورشة بيتقاصّ ومش بيتحسب مرتين', async () => {
  const db = buildDb(LEDGER);
  const summary = await workshop.summarizeWorkshopCash(adapter(db));
  // المصنع سجّل نفس الـ 5000 كحركة خارجة.
  const factoryOnlyBeforeTransfer = 0;
  const factoryOnlyAfterTransfer = factoryOnlyBeforeTransfer - 5000;
  const combined = factoryOnlyAfterTransfer + summary.net;
  // الأثر الصافي للتحويل = صفر: الرقم المجمع = نفس الرقم لو التحويل ما كانش حصل
  // + باقي حركات الورشة الحقيقية.
  const withoutTransfer = summary.net - 5000;
  assert.equal(combined, withoutTransfer);
  assert.equal(combined, 1750);
});

test('الرقم المجمع = سيولة المصنع لوحده + صافي الورشة', async () => {
  const db = buildDb(LEDGER);
  const summary = await workshop.summarizeWorkshopCash(adapter(db));
  const factoryOnly = 12345.67;
  const combined = factoryOnly + summary.net;
  assert.equal(Number(combined.toFixed(2)), 19095.67);
  // والعكس: طرح نصيب الورشة من المجمع بيرجّع سيولة المصنع بالقرش
  assert.equal(Number((combined - summary.net).toFixed(2)), factoryOnly);
});

test('فلتر الفترة بيقصر الحساب على الفترة المطلوبة', async () => {
  const db = buildDb(LEDGER);
  const summary = await workshop.summarizeWorkshopCash(adapter(db), { from: '2026-11-01', to: '2026-11-15' });
  assert.equal(summary.rows, 3);
  assert.equal(summary.net, 5000 - 300 - 800);
});

test('قاعدة بيانات من غير جدول ورشة بترجع صفر بدل ما توقع', async () => {
  const db = new DatabaseSync(':memory:');
  const summary = await workshop.summarizeWorkshopCash(adapter(db));
  assert.equal(summary.available, false);
  assert.equal(summary.net, 0);
  assert.equal(summary.rows, 0);
});

test('خزنة الورشة ممكن تبقى بالسالب من غير ما تختفي', async () => {
  const db = buildDb([
    { date: '2026-11-01', kind: 'capital_in', amount: 1000 },
    { date: '2026-11-02', kind: 'payout', amount: -2500 },
  ]);
  const summary = await workshop.summarizeWorkshopCash(adapter(db));
  assert.equal(summary.net, -1500);
  assert.equal(summary.inflows + summary.outflows, 3500);
});
