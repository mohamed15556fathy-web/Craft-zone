'use strict';

// ---------------------------------------------------------------------------
// فحوصات الحسابات الجديدة في فحص النظام (v10.9)
//
// الاختبار بيشغّل الدالة الحقيقية من module_health.js على قاعدة بيانات حقيقية،
// ويتأكد إنها بتكشف كل نوع انحراف، وبتصنّفه: يتصلح أوتوماتيك ولا محتاج قرار.
// ---------------------------------------------------------------------------

const test = require('node:test');
const assert = require('node:assert/strict');
const { DatabaseSync } = require('node:sqlite');
const health = require('../module_health');

function buildDb() {
  const db = new DatabaseSync(':memory:');
  db.exec(`
    CREATE TABLE orders (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      custName TEXT, status TEXT DEFAULT 'أوردر جديد',
      total_price REAL DEFAULT 0, paid_amount REAL DEFAULT 0, remaining_amount REAL DEFAULT 0,
      group_code TEXT DEFAULT '', item_no INTEGER DEFAULT 1, item_count INTEGER DEFAULT 1,
      alloc_total_price REAL, alloc_paid_amount REAL, alloc_remaining_amount REAL,
      l REAL, w REAL, g REAL, qty INTEGER DEFAULT 0, color TEXT, handle TEXT,
      printType TEXT DEFAULT 'سادة', useReadyStock INTEGER DEFAULT 0, store_ref TEXT DEFAULT '',
      cost_cut REAL DEFAULT 0, cost_print REAL DEFAULT 0, cost_zinc REAL DEFAULT 0, cost_design REAL DEFAULT 0,
      cost_make REAL DEFAULT 0, cost_hand REAL DEFAULT 0, cost_paper REAL DEFAULT 0, cost_hand_fix REAL DEFAULT 0,
      cost_forme REAL DEFAULT 0, cost_lamination REAL DEFAULT 0, cost_breaking REAL DEFAULT 0, cost_stretch REAL DEFAULT 0
    );
    CREATE TABLE order_payments (id INTEGER PRIMARY KEY AUTOINCREMENT, order_id INTEGER, amount REAL);
    CREATE TABLE bags (id INTEGER PRIMARY KEY AUTOINCREMENT, length REAL, width REAL, gusset REAL, color TEXT, handle TEXT, sell_price REAL);
    CREATE TABLE expenses (id INTEGER PRIMARY KEY AUTOINCREMENT, expense_date TEXT, amount REAL, notes TEXT DEFAULT '', linked_to_order INTEGER DEFAULT 0, source_type TEXT DEFAULT '');
    CREATE TABLE workshop_cash_ledger (id INTEGER PRIMARY KEY AUTOINCREMENT, entry_date TEXT, entry_kind TEXT, amount REAL, delta REAL, note TEXT DEFAULT '');
    CREATE TABLE workshop_costs (id INTEGER PRIMARY KEY AUTOINCREMENT, cost_date TEXT, cost_type TEXT, item_name TEXT, total_amount REAL);
    CREATE TABLE app_settings (setting_key TEXT PRIMARY KEY, setting_value TEXT);
  `);
  return db;
}

function register(db) {
  const ctx = {
    app: { get() {}, post() {}, put() {}, delete() {} },
    runAsync: async () => ({}),
    getAsync: async (sql, params = []) => {
      const stmt = db.prepare(sql);
      return stmt.get(...(Array.isArray(params) ? params : [params]));
    },
    allAsync: async (sql, params = []) => {
      const stmt = db.prepare(sql);
      return stmt.all(...(Array.isArray(params) ? params : [params]));
    },
    num: (v, d = 0) => (Number.isFinite(Number(v)) ? Number(v) : d),
    roundMoney: (v) => Math.round((Number(v) + Number.EPSILON) * 100) / 100,
    recordAudit: async () => {},
    authRequired: () => {},
    requirePerm: () => {},
    requireAnyPerm: () => {},
    modules: {},
  };
  return health.register(ctx);
}

async function runChecks(db) {
  const mod = register(db);
  const issues = await mod.accountingGapChecks();
  const byTitle = {};
  for (const issue of issues) {
    byTitle[issue.title] = byTitle[issue.title] || { count: 0, issues: [] };
    byTitle[issue.title].count += 1;
    byTitle[issue.title].issues.push(issue);
  }
  return { issues, byTitle };
}

test('بيكشف مدفوع أوردر مش مطابق لدفعاته ويقول إنه يتصلح', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO orders (custName,total_price,paid_amount) VALUES ('عميل',1000,900)`).run();
  db.prepare(`INSERT INTO order_payments (order_id,amount) VALUES (1,300)`).run();
  const { byTitle } = await runChecks(db);
  const hit = byTitle['مدفوع الأوردر مش مطابق لدفعاته'];
  assert.ok(hit, 'الفحص لازم يشتغل');
  assert.equal(hit.count, 1);
  assert.equal(hit.issues[0].data.repair_mode, 'auto');
  assert.equal(hit.issues[0].data.repair_key, 'accounting_order_paid_sync');
  assert.equal(hit.issues[0].data.stored, 900);
  assert.equal(hit.issues[0].data.real, 300);
});

test('مبيكشفش أوردر مدفوعه مطابق لدفعاته', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO orders (custName,total_price,paid_amount) VALUES ('عميل',1000,300)`).run();
  db.prepare(`INSERT INTO order_payments (order_id,amount) VALUES (1,300)`).run();
  const { byTitle } = await runChecks(db);
  assert.equal(byTitle['مدفوع الأوردر مش مطابق لدفعاته'], undefined);
});

test('بيكشف توزيع مجموعة مش مساوي إجماليها', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO orders (custName,total_price,paid_amount,group_code,item_no,item_count,alloc_total_price,alloc_paid_amount) VALUES ('م',1000,300,'G1',1,2,600,180)`).run();
  db.prepare(`INSERT INTO orders (custName,total_price,paid_amount,group_code,item_no,item_count,alloc_total_price,alloc_paid_amount) VALUES ('م',0,0,'G1',2,2,100,120)`).run();
  const { byTitle } = await runChecks(db);
  const hit = byTitle['توزيع أصناف المجموعة مش مساوي إجماليها'];
  assert.ok(hit);
  assert.equal(hit.issues[0].data.repair_key, 'accounting_group_alloc_sync');
  assert.equal(hit.issues[0].data.order_id, 1, 'الإصلاح بيتم على قائد المجموعة');
});

test('مجموعة متوزعة صح مبقتش مشكلة', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO orders (custName,total_price,paid_amount,group_code,item_no,item_count,alloc_total_price,alloc_paid_amount) VALUES ('م',1000,300,'G1',1,2,600,180)`).run();
  db.prepare(`INSERT INTO orders (custName,total_price,paid_amount,group_code,item_no,item_count,alloc_total_price,alloc_paid_amount) VALUES ('م',0,0,'G1',2,2,400,120)`).run();
  const { byTitle } = await runChecks(db);
  assert.equal(byTitle['توزيع أصناف المجموعة مش مساوي إجماليها'], undefined);
});

test('بيكشف تحويل ورشة من غير حركة مقابلة ومبيمسحهوش', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO workshop_cash_ledger (entry_date,entry_kind,amount,delta,note) VALUES ('2026-12-10','capital_in',700,700,'تحويل من المصنع')`).run();
  const { byTitle } = await runChecks(db);
  const hit = byTitle['تحويل ورشة من غير حركة مقابلة في المصنع'];
  assert.ok(hit);
  assert.equal(hit.issues[0].data.repair_mode, 'manual', 'مفيش إصلاح تلقائي لفلوس');
});

test('التحويل المقابل في المصنع بيخلي الفحص يعدي', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO workshop_cash_ledger (entry_date,entry_kind,amount,delta,note) VALUES ('2026-12-10','capital_in',700,700,'تحويل من المصنع')`).run();
  db.prepare(`INSERT INTO expenses (expense_date,amount,notes) VALUES ('2026-12-10',700,'تحويل للورشة')`).run();
  const { byTitle } = await runChecks(db);
  assert.equal(byTitle['تحويل ورشة من غير حركة مقابلة في المصنع'], undefined);
});

test('بيكشف مصروف مكرر بين الورشة والمصنع ومبيحذفوش', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO workshop_costs (cost_date,cost_type,item_name,total_amount) VALUES ('2026-12-11','غراء','غراء',800)`).run();
  db.prepare(`INSERT INTO expenses (expense_date,amount,notes) VALUES ('2026-12-11',800,'مصروف ورشة')`).run();
  const { byTitle } = await runChecks(db);
  const hit = byTitle['مصروف متسجل في الورشة والمصنع'];
  assert.ok(hit);
  assert.equal(hit.issues[0].data.repair_mode, 'manual');
  assert.equal(db.prepare('SELECT COUNT(*) c FROM expenses').get().c, 1, 'مفيش حذف');
});

test('بيكشف سعر أوردر جاهز مختلف عن سعر المخزن ويوري الرقمين', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO bags (length,width,gusset,color,handle,sell_price) VALUES (20,15,5,'بني','بيد',6.59)`).run();
  db.prepare(`INSERT INTO orders (custName,total_price,qty,l,w,g,color,handle,useReadyStock) VALUES ('عميل',3000,500,20,15,5,'بني','بيد',1)`).run();
  const { byTitle } = await runChecks(db);
  const hit = byTitle['سعر أوردر جاهز مختلف عن سعر المخزن'];
  assert.ok(hit);
  assert.equal(hit.issues[0].data.repair_mode, 'manual', 'السعر قرار المستخدم');
  assert.match(hit.issues[0].details, /3295\.00/);
});

test('سعر المخزن الجاهز المطابق مش مشكلة', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO bags (length,width,gusset,color,handle,sell_price) VALUES (20,15,5,'بني','بيد',6.59)`).run();
  db.prepare(`INSERT INTO orders (custName,total_price,qty,l,w,g,color,handle,useReadyStock) VALUES ('عميل',3295,500,20,15,5,'بني','بيد',1)`).run();
  const { byTitle } = await runChecks(db);
  assert.equal(byTitle['سعر أوردر جاهز مختلف عن سعر المخزن'], undefined);
});

test('بيكشف أوردر سعره أقل من تكلفته', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO orders (custName,total_price,cost_paper,cost_make) VALUES ('خسارة',500,600,120)`).run();
  const { byTitle } = await runChecks(db);
  assert.ok(byTitle['أوردر سعره أقل من تكلفته']);
});

test('بيكشف ربط متجر مكرر على أوردرين', async () => {
  const db = buildDb();
  db.prepare(`INSERT INTO orders (custName,total_price,store_ref) VALUES ('أ',100,'CZ-1')`).run();
  db.prepare(`INSERT INTO orders (custName,total_price,store_ref) VALUES ('ب',200,'CZ-1')`).run();
  const { byTitle } = await runChecks(db);
  assert.ok(byTitle['ربط متجر مكرر على أكتر من أوردر']);
});

test('قاعدة بيانات فاضية مبتطلعش أي مشكلة', async () => {
  const db = buildDb();
  const { issues } = await runChecks(db);
  assert.deepEqual(issues, []);
});
