'use strict';

// ---------------------------------------------------------------------------
// اختبار الثبات المحاسبي لتوزيع إجمالي الأوردر على أصنافه (v10.7).
//
// القاعدة اللي لازم تتحقق: شاشة المديونيات وإجمالي «مدفوع» الأوردرات لازم
// يفضلوا بنفس الرقم بالقرش قبل وبعد التوزيع. التوزيع بيتحفظ في أعمدة مستقلة
// (alloc_*) والأعمدة الأصلية مبتتلمسش، والاختبار ده بيثبت الاتنين على قاعدة
// بيانات حقيقية بنفس استعلامات السيرفر.
// ---------------------------------------------------------------------------

const test = require('node:test');
const assert = require('node:assert/strict');
const { DatabaseSync } = require('node:sqlite');
const pricing = require('../lib/order_pricing');

const RECEIVABLES_SUMMARY_SQL = `SELECT COUNT(*) orders_count, COALESCE(SUM(total_price),0) total_amount, COALESCE(SUM(paid_amount),0) paid_amount, COALESCE(SUM(remaining_amount),0) remaining_amount FROM orders WHERE COALESCE(remaining_amount,0) > 0 AND TRIM(COALESCE(status,'')) != 'مرتجع'`;

const RECEIVABLES_ROWS_SQL = `SELECT id,total_price,paid_amount,remaining_amount FROM orders WHERE COALESCE(remaining_amount,0) > 0 AND TRIM(COALESCE(status,'')) != 'مرتجع' ORDER BY id`;

function buildDatabase() {
  const db = new DatabaseSync(':memory:');
  db.exec(`CREATE TABLE orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    custName TEXT,
    status TEXT DEFAULT 'أوردر جديد',
    total_price REAL,
    paid_amount REAL,
    remaining_amount REAL,
    group_code TEXT DEFAULT '',
    item_no INTEGER DEFAULT 1,
    item_count INTEGER DEFAULT 1,
    alloc_total_price REAL,
    alloc_paid_amount REAL,
    alloc_remaining_amount REAL
  )`);
  const insert = db.prepare(`INSERT INTO orders (custName,status,total_price,paid_amount,remaining_amount,group_code,item_no,item_count) VALUES (?,?,?,?,?,?,?,?)`);
  // أوردر مفرد آجل
  insert.run('عميل مفرد', 'أوردر جديد', 690, 0, 690, '', 1, 1);
  // أوردر مفرد بعربون
  insert.run('عميل عربون', 'تحت الإنتاج', 1270, 500, 770, '', 1, 1);
  // مجموعة 3 أصناف بعربون: الإجمالي والعربون على أول صنف فقط (شكل التخزين الحالي)
  insert.run('عميل مجمع', 'أوردر جديد', 3393.08, 987.92, 2405.16, 'GRP-1', 1, 3);
  insert.run('عميل مجمع', 'أوردر جديد', 0, 0, 0, 'GRP-1', 2, 3);
  insert.run('عميل مجمع', 'أوردر جديد', 0, 0, 0, 'GRP-1', 3, 3);
  // مجموعة مدفوعة بالكامل
  insert.run('عميل مدفوع', 'أوردر جديد', 2000, 2000, 0, 'GRP-2', 1, 2);
  insert.run('عميل مدفوع', 'أوردر جديد', 0, 0, 0, 'GRP-2', 2, 2);
  // أوردر مرتجع (مش داخل في المديونيات)
  insert.run('عميل مرتجع', 'مرتجع', 900, 300, 0, '', 1, 1);
  return db;
}

function snapshot(db) {
  return {
    summary: { ...db.prepare(RECEIVABLES_SUMMARY_SQL).get() },
    rows: db.prepare(RECEIVABLES_ROWS_SQL).all().map((row) => ({ ...row })),
  };
}

// نفس اللي بيحصل في applyGroupItemAllocations: الأعمدة الأصلية مبتتلمسش،
// والتوزيع بيتكتب في alloc_* بس.
function applyAllocations(db, { groupCode, weights }) {
  const rows = db.prepare(`SELECT * FROM orders WHERE TRIM(COALESCE(group_code,''))=? ORDER BY item_no ASC, id ASC`).all(groupCode);
  const groupTotal = rows.reduce((sum, row) => sum + Number(row.total_price || 0), 0);
  const groupPaid = rows.reduce((sum, row) => sum + Number(row.paid_amount || 0), 0);
  const shares = pricing.itemAllocations({ weights, groupTotal, groupPaid, status: rows[0].status });
  const update = db.prepare(`UPDATE orders SET alloc_total_price=?, alloc_paid_amount=?, alloc_remaining_amount=? WHERE id=?`);
  rows.forEach((row, index) => {
    const share = shares[index];
    update.run(share.total, share.paid, share.remaining, row.id);
  });
  return shares;
}

test('المديونيات ومدفوع الأوردرات مبيتغيروش بالقرش بعد التوزيع', () => {
  const db = buildDatabase();
  const before = snapshot(db);

  applyAllocations(db, { groupCode: 'GRP-1', weights: [1234.56, 1000, 1158.52] });
  applyAllocations(db, { groupCode: 'GRP-2', weights: [1500, 500] });

  const after = snapshot(db);
  assert.deepEqual(after.summary, before.summary, 'إجمالي المديونيات ومدفوع الأوردرات لازم يفضلوا زي ما هما');
  assert.deepEqual(after.rows, before.rows, 'صفوف المديونيات لازم تفضل بنفس الأرقام وبنفس عدد الصفوف');
});

test('الأعمدة الأصلية للأوردرات مبتتغيرش خالص', () => {
  const db = buildDatabase();
  const original = db.prepare(`SELECT id,total_price,paid_amount,remaining_amount FROM orders ORDER BY id`).all().map((row) => ({ ...row }));
  applyAllocations(db, { groupCode: 'GRP-1', weights: [1234.56, 1000, 1158.52] });
  const current = db.prepare(`SELECT id,total_price,paid_amount,remaining_amount FROM orders ORDER BY id`).all().map((row) => ({ ...row }));
  assert.deepEqual(current, original);
});

test('توزيع الأصناف بيجمع لإجمالي المجموعة بالظبط', () => {
  const db = buildDatabase();
  const shares = applyAllocations(db, { groupCode: 'GRP-1', weights: [1234.56, 1000, 1158.52] });
  const sumTotal = Number(shares.reduce((s, r) => s + r.total, 0).toFixed(2));
  const sumPaid = Number(shares.reduce((s, r) => s + r.paid, 0).toFixed(2));
  assert.equal(sumTotal, 3393.08);
  assert.equal(sumPaid, 987.92);
  const stored = db.prepare(`SELECT COALESCE(SUM(alloc_total_price),0) t, COALESCE(SUM(alloc_paid_amount),0) p FROM orders WHERE group_code='GRP-1'`).get();
  assert.equal(Number(stored.t).toFixed(2), '3393.08');
  assert.equal(Number(stored.p).toFixed(2), '987.92');
});

test('الأوردرات القديمة اللي ملهاش توزيع بتفضل بتظهر بنفس قيمتها القديمة', () => {
  const db = buildDatabase();
  const fallback = db.prepare(`SELECT id, COALESCE(alloc_total_price,total_price) AS shown FROM orders WHERE group_code='' ORDER BY id`).all().map((row) => ({ ...row }));
  assert.deepEqual(fallback, [{ id: 1, shown: 690 }, { id: 2, shown: 1270 }, { id: 8, shown: 900 }]);
});

test('التوزيع بيدي كل صنف نصيبه من الإيراد بدل ما كله يقع على الصنف الأول', () => {
  const db = buildDatabase();
  const shares = applyAllocations(db, { groupCode: 'GRP-1', weights: [1234.56, 1158.52, 1000] });
  assert.ok(shares[1].total > 0 && shares[2].total > 0, 'الأصناف التانية لازم يبقى ليها إيراد');
  assert.ok(shares[0].total > shares[1].total);
  assert.ok(shares[1].total > shares[2].total);
});
