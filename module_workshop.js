'use strict';
const { ensureWorkshopActivity, workshopWrite, stripMeta } = require('./lib/workshop_activity');
const { ensureBooksSchema, makeBooksQueries } = require('./lib/workshop_books');
const { makeActivityQueries } = require('./lib/workshop_activity_queries');
/* ============================================================================
   Craft Zone — وحدة الورشة (v10.0)
   ----------------------------------------------------------------------------
   ورشة الصنايعية. الوحدة دي معزولة تمامًا عن حسابات المصنع: ليها رأس مالها
   وخزنتها لوحدها، وكل حركة فلوس فيها بتتسجل في workshop_cash_ledger بس —
   ما بتلمسش الخزنة العامة ولا صفحة الحسابات ولا المخزون ولا الأوردرات.

   الجديد في v10.0:
     • الصنايعي بقى ليه «نظام حساب»: باليومية أو بالساعة.
       - باليومية → المستحق = اليومية × جزء اليوم (يوم/نص/ربع) + إضافي − خصم
       - بالساعة  → المستحق = سعر الساعة × عدد الساعات + إضافي − خصم
       في الحالتين القبض بيفضل آخر الأسبوع زي ما هو (يوميات مستحقة تتجمّع
       وتتقفل بالقبض).
     • الخامات والمصاريف اتوحّدوا في حاجة واحدة: «مصروفات الورشة»
       (workshop_costs). بتختار البند (خامة/كهربا/إيجار/نقل/...) وتحط الكمية
       والسعر والإجمالي. الجداول القديمة بتتنقل أوتوماتيك لمرة واحدة.
     • قسم جديد: «إنتاج الورشة» — بتسجل الشغلانة استلمت كام شنطة، اسمها،
       ورقم الأوردر لو ليها علاقة بصفحة الأوردرات (مرجع للقراءة بس، من غير أي
       ربط مالي)، وقيمة الشغلانة والمكسب فيها.
     • ربح وخسارة الورشة = إيراد الإنتاج − (يوميات + مصروفات).
     • رصيد خزنة الورشة مسموح يكون بالسالب عادي (عجز) — مفيش أي مانع.

   الفكرة المحاسبية:
     • الحضور (يومية/ساعات) → «مستحق» للصنايعي، مش صرف كاش.
     • السلفة              → كاش خارج فعلاً، وبتتخصم من مستحقاته.
     • القبض الأسبوعي      → كاش خارج فعلاً، وبيقفل المستحق.
       مستحق الصنايعي = إجمالي المستحق − السلف − المقبوض.
     • مصروفات الورشة      → كاش خارج + تكلفة تشغيل.
     • تحصيل إنتاج          → كاش داخل خزنة الورشة.
     • رأس المال           → كاش داخل خزنة الورشة.
   ========================================================================== */

const WORKSHOP_CASH_KINDS = {
  capital_in:    { sign: +1, label: 'إضافة تمويل للورشة' },
  income_in:     { sign: +1, label: 'تحصيل شغل الورشة' },
  capital_out:   { sign: -1, label: 'سحب من رأس المال' },
  advance:       { sign: -1, label: 'سلفة صنايعي' },
  payout:        { sign: -1, label: 'قبض صنايعي' },
  cost:          { sign: -1, label: 'مصروف ورشة' },
  production_in: { sign: +1, label: 'تحصيل إنتاج' },
  // أنواع قديمة — بتفضل موجودة علشان الحركات المتسجلة قبل التوحيد ما تتكسرش
  material:      { sign: -1, label: 'شراء خامات' },
  expense:       { sign: -1, label: 'مصروف ورشة' },
  adjust_in:     { sign: +1, label: 'تسوية بالزيادة' },
  adjust_out:    { sign: -1, label: 'تسوية بالنقص' },
};

// البنود الجاهزة اللي بتظهر في قائمة المصروف. أي بند جديد بيتكتب مرة واحدة
// وبيتضاف للقائمة أوتوماتيك في المرات الجاية.
const WORKSHOP_DEFAULT_COST_TYPES = [
  'خامات', 'غراء ولزق', 'ورق وكرتون', 'كهربا', 'مياه', 'إيجار', 'نقل ومواصلات',
  'صيانة وإصلاح', 'عدد وأدوات', 'بوفيه وضيافة', 'تليفون وانترنت', 'نظافة', 'متنوع',
];

const PAY_TYPES = { daily: 'باليومية', hourly: 'بالساعة' };

function register(ctx) {
  const {
    app, runAsync, getAsync, allAsync, addColumnIfMissing,
    authRequired, requirePerm, requireAnyPerm,
    num, roundMoney, recordAudit, hasPerm, getCachedSetting,
    attachDisplayNoForRows, summarizeStoredGroupFinancials, getOrderIdsForDisplayNo,
  } = ctx;

  const tracked = (req, sql, params) => workshopWrite(runAsync, req, sql, params);
  const actorName = (req) => String(req?.user?.full_name || req?.user?.username || 'system');
  const today = () => new Date().toISOString().slice(0, 10);
  const clean = (v) => String(v ?? '').trim();
  const payTypeOf = (v) => (clean(v) === 'hourly' ? 'hourly' : 'daily');

  /* ===================== 1) الجداول ===================== */
  async function ensureWorkshopSchema() {
    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_workers (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT UNIQUE,
      phone TEXT DEFAULT '',
      national_id TEXT DEFAULT '',
      job_title TEXT DEFAULT '',
      pay_type TEXT DEFAULT 'daily',
      daily_wage REAL DEFAULT 0,
      hourly_rate REAL DEFAULT 0,
      default_hours REAL DEFAULT 8,
      start_date TEXT DEFAULT CURRENT_DATE,
      is_active INTEGER DEFAULT 1,
      notes TEXT DEFAULT '',
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['phone', "TEXT DEFAULT ''"], ['national_id', "TEXT DEFAULT ''"], ['job_title', "TEXT DEFAULT ''"],
      ['pay_type', "TEXT DEFAULT 'daily'"], ['daily_wage', 'REAL DEFAULT 0'], ['hourly_rate', 'REAL DEFAULT 0'],
      ['default_hours', 'REAL DEFAULT 8'], ['start_date', 'TEXT DEFAULT CURRENT_DATE'], ['is_active', 'INTEGER DEFAULT 1'],
      ['notes', "TEXT DEFAULT ''"], ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_workers', n, d);
    // v10.20: نوع الصنايعي (صنايعي ورشة / بيركّب يد) + سعر الألف يد
    for (const [n, d] of [['worker_kind', "TEXT DEFAULT 'craftsman'"], ['handle_rate', 'REAL DEFAULT 0'], ['piece_rate', 'REAL DEFAULT 0']])
      await addColumnIfMissing('workshop_workers', n, d);
    await runAsync(`UPDATE workshop_workers SET pay_type='daily' WHERE pay_type IS NULL OR TRIM(pay_type)=''`);
    await runAsync(`UPDATE workshop_workers SET worker_kind='craftsman' WHERE worker_kind IS NULL OR TRIM(worker_kind)=''`);

    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_attendance (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      worker_id INTEGER DEFAULT 0,
      worker_name TEXT DEFAULT '',
      work_date TEXT DEFAULT CURRENT_DATE,
      pay_type TEXT DEFAULT 'daily',
      day_fraction REAL DEFAULT 1,
      daily_wage REAL DEFAULT 0,
      hours REAL DEFAULT 0,
      hourly_rate REAL DEFAULT 0,
      amount REAL DEFAULT 0,
      extra_amount REAL DEFAULT 0,
      deduction_amount REAL DEFAULT 0,
      note TEXT DEFAULT '',
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['worker_name', "TEXT DEFAULT ''"], ['pay_type', "TEXT DEFAULT 'daily'"], ['day_fraction', 'REAL DEFAULT 1'],
      ['daily_wage', 'REAL DEFAULT 0'], ['hours', 'REAL DEFAULT 0'], ['hourly_rate', 'REAL DEFAULT 0'],
      ['amount', 'REAL DEFAULT 0'], ['extra_amount', 'REAL DEFAULT 0'], ['deduction_amount', 'REAL DEFAULT 0'],
      ['note', "TEXT DEFAULT ''"], ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_attendance', n, d);
    await runAsync(`UPDATE workshop_attendance SET pay_type='daily' WHERE pay_type IS NULL OR TRIM(pay_type)=''`);
    // v10.20: سطر الشغل بقى منه أنواع — يوم/ساعة، مقاولة، تركيب يد
    for (const [n, d] of [['entry_kind', "TEXT DEFAULT 'work'"], ['piece_qty', 'REAL DEFAULT 0'], ['piece_rate', 'REAL DEFAULT 0']])
      await addColumnIfMissing('workshop_attendance', n, d);
    await runAsync(`UPDATE workshop_attendance SET entry_kind='work' WHERE entry_kind IS NULL OR TRIM(entry_kind)=''`);
    // الفهرس الفريد القديم كان بيمنع أكتر من سطر في نفس اليوم لنفس الصنايعي،
    // وده مش صح بعد ما بقى فيه مقاولة وساعات في نفس اليوم.
    await runAsync(`DROP INDEX IF EXISTS idx_workshop_attendance_day`);
    await runAsync(`CREATE INDEX IF NOT EXISTS idx_workshop_attendance_worker_day ON workshop_attendance(worker_id, work_date)`);

    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_advances (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      worker_id INTEGER DEFAULT 0,
      worker_name TEXT DEFAULT '',
      advance_date TEXT DEFAULT CURRENT_DATE,
      amount REAL DEFAULT 0,
      note TEXT DEFAULT '',
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['worker_name', "TEXT DEFAULT ''"], ['advance_date', 'TEXT DEFAULT CURRENT_DATE'], ['amount', 'REAL DEFAULT 0'],
      ['note', "TEXT DEFAULT ''"], ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_advances', n, d);

    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_payouts (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      worker_id INTEGER DEFAULT 0,
      worker_name TEXT DEFAULT '',
      period_from TEXT DEFAULT '',
      period_to TEXT DEFAULT '',
      payout_date TEXT DEFAULT CURRENT_DATE,
      earned_amount REAL DEFAULT 0,
      advances_amount REAL DEFAULT 0,
      bonus_amount REAL DEFAULT 0,
      deduction_amount REAL DEFAULT 0,
      net_amount REAL DEFAULT 0,
      note TEXT DEFAULT '',
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['worker_name', "TEXT DEFAULT ''"], ['period_from', "TEXT DEFAULT ''"], ['period_to', "TEXT DEFAULT ''"],
      ['payout_date', 'TEXT DEFAULT CURRENT_DATE'], ['earned_amount', 'REAL DEFAULT 0'], ['advances_amount', 'REAL DEFAULT 0'],
      ['bonus_amount', 'REAL DEFAULT 0'], ['deduction_amount', 'REAL DEFAULT 0'], ['net_amount', 'REAL DEFAULT 0'],
      ['note', "TEXT DEFAULT ''"], ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_payouts', n, d);

    /* ---- الجدول الموحّد للخامات والمصاريف ---- */
    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_costs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      cost_date TEXT DEFAULT CURRENT_DATE,
      cost_type TEXT DEFAULT 'خامات',
      item_name TEXT DEFAULT '',
      qty REAL DEFAULT 0,
      unit TEXT DEFAULT '',
      unit_price REAL DEFAULT 0,
      total_amount REAL DEFAULT 0,
      supplier_name TEXT DEFAULT '',
      note TEXT DEFAULT '',
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['cost_date', 'TEXT DEFAULT CURRENT_DATE'], ['cost_type', "TEXT DEFAULT 'خامات'"],
      ['item_name', "TEXT DEFAULT ''"], ['qty', 'REAL DEFAULT 0'], ['unit', "TEXT DEFAULT ''"],
      ['unit_price', 'REAL DEFAULT 0'], ['total_amount', 'REAL DEFAULT 0'], ['supplier_name', "TEXT DEFAULT ''"],
      ['note', "TEXT DEFAULT ''"], ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_costs', n, d);
    await runAsync(`CREATE INDEX IF NOT EXISTS idx_workshop_costs_date ON workshop_costs(cost_date)`);

    /* ---- إنتاج الورشة ---- */
    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_production (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      prod_date TEXT DEFAULT CURRENT_DATE,
      job_name TEXT DEFAULT '',
      order_id INTEGER DEFAULT 0,
      order_ref TEXT DEFAULT '',
      customer_name TEXT DEFAULT '',
      qty REAL DEFAULT 0,
      unit_price REAL DEFAULT 0,
      total_amount REAL DEFAULT 0,
      cost_amount REAL DEFAULT 0,
      profit_amount REAL DEFAULT 0,
      status TEXT DEFAULT 'تحت التنفيذ',
      collected INTEGER DEFAULT 0,
      note TEXT DEFAULT '',
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['prod_date', 'TEXT DEFAULT CURRENT_DATE'], ['job_name', "TEXT DEFAULT ''"],
      ['order_id', 'INTEGER DEFAULT 0'], ['order_ref', "TEXT DEFAULT ''"], ['customer_name', "TEXT DEFAULT ''"],
      ['qty', 'REAL DEFAULT 0'], ['unit_price', 'REAL DEFAULT 0'], ['total_amount', 'REAL DEFAULT 0'],
      ['cost_amount', 'REAL DEFAULT 0'], ['profit_amount', 'REAL DEFAULT 0'], ['status', "TEXT DEFAULT 'تحت التنفيذ'"],
      ['collected', 'INTEGER DEFAULT 0'], ['note', "TEXT DEFAULT ''"],
      ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_production', n, d);
    await runAsync(`CREATE INDEX IF NOT EXISTS idx_workshop_production_date ON workshop_production(prod_date)`);

    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_cash_ledger (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      entry_date TEXT DEFAULT CURRENT_DATE,
      entry_kind TEXT DEFAULT 'capital_in',
      amount REAL DEFAULT 0,
      delta REAL DEFAULT 0,
      balance_before REAL DEFAULT 0,
      balance_after REAL DEFAULT 0,
      note TEXT DEFAULT '',
      source_type TEXT DEFAULT 'manual',
      source_ref TEXT DEFAULT '',
      is_auto INTEGER DEFAULT 0,
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['entry_kind', "TEXT DEFAULT 'capital_in'"], ['amount', 'REAL DEFAULT 0'], ['delta', 'REAL DEFAULT 0'],
      ['balance_before', 'REAL DEFAULT 0'], ['balance_after', 'REAL DEFAULT 0'], ['note', "TEXT DEFAULT ''"],
      ['source_type', "TEXT DEFAULT 'manual'"], ['source_ref', "TEXT DEFAULT ''"], ['is_auto', 'INTEGER DEFAULT 0'],
      ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_cash_ledger', n, d);
    await runAsync(`CREATE INDEX IF NOT EXISTS idx_workshop_cash_source ON workshop_cash_ledger(source_type, source_ref)`);

    /* ---- v10.20: الخصومات (بالساعات أو بالفلوس) والاعتماد الأسبوعي ---- */
    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_deductions (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      worker_id INTEGER DEFAULT 0,
      worker_name TEXT DEFAULT '',
      ded_date TEXT DEFAULT CURRENT_DATE,
      mode TEXT DEFAULT 'money',
      hours REAL DEFAULT 0,
      rate REAL DEFAULT 0,
      amount REAL DEFAULT 0,
      reason TEXT DEFAULT '',
      source TEXT DEFAULT 'manual',
      attendance_id INTEGER DEFAULT 0,
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      created_by TEXT DEFAULT ''
    )`);
    for (const [n, d] of [['worker_name', "TEXT DEFAULT ''"], ['mode', "TEXT DEFAULT 'money'"], ['hours', 'REAL DEFAULT 0'],
      ['rate', 'REAL DEFAULT 0'], ['amount', 'REAL DEFAULT 0'], ['reason', "TEXT DEFAULT ''"], ['source', "TEXT DEFAULT 'manual'"],
      ['attendance_id', 'INTEGER DEFAULT 0'], ['created_at', 'TEXT DEFAULT CURRENT_TIMESTAMP'], ['created_by', "TEXT DEFAULT ''"]])
      await addColumnIfMissing('workshop_deductions', n, d);
    await runAsync(`CREATE INDEX IF NOT EXISTS idx_workshop_deductions_worker_date ON workshop_deductions(worker_id, ded_date)`);

    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_week_approvals (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      worker_id INTEGER DEFAULT 0,
      worker_name TEXT DEFAULT '',
      week_from TEXT DEFAULT '',
      week_to TEXT DEFAULT '',
      status TEXT DEFAULT 'approved',
      totals_json TEXT DEFAULT '',
      note TEXT DEFAULT '',
      approved_by TEXT DEFAULT '',
      approved_at TEXT DEFAULT CURRENT_TIMESTAMP
    )`);
    await runAsync(`CREATE UNIQUE INDEX IF NOT EXISTS idx_workshop_week_approval ON workshop_week_approvals(worker_id, week_from, week_to)`);

    await runAsync(`CREATE TABLE IF NOT EXISTS workshop_migrations (
      name TEXT PRIMARY KEY,
      ran_at TEXT DEFAULT CURRENT_TIMESTAMP
    )`);

    await migrateLegacyCosts();
    await migrateLegacyDeductions();
    await seedRealRoster();
    await addColumnIfMissing('workshop_attendance','fixed_amount','REAL');
    await addColumnIfMissing('workshop_attendance','size_note',"TEXT DEFAULT ''");
    await ensureBooksSchema(runAsync);
    await ensureWorkshopActivity({ runAsync, addColumnIfMissing, runOnce });
  }

  /* بيشغّل خطوة ترحيل مرة واحدة بس، ومش بيرجّعها تاني لو اتعملت. */
  async function runOnce(name, fn) {
    const done = await getAsync(`SELECT name FROM workshop_migrations WHERE name=?`, [name]);
    if (done) return false;
    await fn();
    await runAsync(`INSERT OR IGNORE INTO workshop_migrations (name) VALUES (?)`, [name]);
    return true;
  }

  /* ---- ترحيل الخصومات القديمة ----
     الخصم قبل v10.20 كان متسجل جوه سطر اليومية (deduction_amount) وبيتخصم من
     المستحق. بقى ليه جدول لوحده، فبننقل القديم وبنرجّع المستحق في سطر اليومية
     لقيمته قبل الخصم — كده الصافي ما بيتغيّرش ولا بيتحسب مرتين. */
  async function migrateLegacyDeductions() {
    await runOnce('deductions_to_own_table_v1', async () => {
      const rows = await allAsync(`SELECT id, worker_id, worker_name, work_date, deduction_amount, note FROM workshop_attendance WHERE COALESCE(deduction_amount,0) > 0`);
      for (const r of rows) {
        await runAsync(`INSERT INTO workshop_deductions (worker_id,worker_name,ded_date,mode,hours,rate,amount,reason,source,attendance_id,created_by)
          VALUES (?,?,?,'money',0,0,?,?,'legacy_attendance',?,'system')`,
          [num(r.worker_id), clean(r.worker_name), clean(r.work_date) || today(), roundMoney(num(r.deduction_amount)), clean(r.note) || 'خصم مسجل قبل التحديث', num(r.id)]);
        await runAsync(`UPDATE workshop_attendance SET amount=ROUND(amount + deduction_amount,2), deduction_amount=0 WHERE id=?`, [num(r.id)]);
      }
    });
  }

  /* ---- قائمة الصنايعية الحقيقية ----
     أسماء محمد نفسه (16 ديسمبر 2026): سبع صنايعية ورشة + تلات حريم بيركّبوا يد
     وبيتحاسبوا على كل 1000 يد. الأسعار بتتسجل من الصفحة (صفر لحد ما يبعتها). */
  const REAL_ROSTER = {
    craftsmen: ['ياسر', 'عبده', 'عبده العفيري', 'صبحي', 'نونو', 'محمد سعد', 'بودي'],
    mounters: ['أم عبير', 'أم ياسين', 'أم إسلام'],
  };

  async function seedRealRoster() {
    await runOnce('real_roster_v1', async () => {
      const norm = (v) => clean(v).replace(/\s+/g, ' ').toLowerCase();
      const existing = await allAsync(`SELECT id, name FROM workshop_workers`);
      const byName = new Map(existing.map(w => [norm(w.name), w.id]));
      for (const name of REAL_ROSTER.mounters) {
        const id = byName.get(norm(name));
        if (id) await runAsync(`UPDATE workshop_workers SET worker_kind='handle_mounter', job_title=CASE WHEN TRIM(COALESCE(job_title,''))='' THEN 'تركيب يد' ELSE job_title END WHERE id=?`, [id]);
      }
      for (const name of REAL_ROSTER.craftsmen) {
        const id = byName.get(norm(name));
        if (id) { await runAsync(`UPDATE workshop_workers SET worker_kind='craftsman' WHERE id=?`, [id]); continue; }
        await runAsync(`INSERT OR IGNORE INTO workshop_workers (name, job_title, pay_type, daily_wage, hourly_rate, default_hours, is_active, worker_kind, handle_rate, created_by)
          VALUES (?, 'تصنيع', 'hourly', 0, 0, 8, 1, 'craftsman', 0, 'system')`, [name]);
      }
      for (const name of REAL_ROSTER.mounters) {
        const id = byName.get(norm(name));
        if (id) continue;
        await runAsync(`INSERT OR IGNORE INTO workshop_workers (name, job_title, pay_type, daily_wage, hourly_rate, default_hours, is_active, worker_kind, handle_rate, created_by)
          VALUES (?, 'تركيب يد', 'hourly', 0, 0, 8, 1, 'handle_mounter', 0, 'system')`, [name]);
      }
    });
  }

  /* ---- ترحيل الخامات والمصاريف القديمة لجدول المصروفات الموحّد ----
     بيشتغل مرة واحدة بس (لأن السطور بتتشال من الجدول القديم بعد النقل)،
     وبيحوّل كمان حركة الخزنة المرتبطة بيها علشان الرصيد ما يتغيّرش. */
  async function migrateLegacyCosts() {
    const hasTable = async (t) => !!(await getAsync(`SELECT name FROM sqlite_master WHERE type='table' AND name=?`, [t]));
    let migrated = 0;

    if (await hasTable('workshop_materials')) {
      const rows = await allAsync(`SELECT * FROM workshop_materials`);
      for (const r of rows) {
        const ins = await runAsync(
          `INSERT INTO workshop_costs (cost_date,cost_type,item_name,qty,unit,unit_price,total_amount,supplier_name,note,created_by)
           VALUES (?,?,?,?,?,?,?,?,?,?)`,
          [clean(r.purchase_date) || today(), clean(r.category) || 'خامات', clean(r.item_name), num(r.qty), clean(r.unit),
            roundMoney(num(r.unit_price)), roundMoney(num(r.total_amount)), clean(r.supplier_name), clean(r.note), clean(r.created_by)]);
        await runAsync(`UPDATE workshop_cash_ledger SET source_type='workshop_cost', source_ref=?, entry_kind='cost' WHERE source_type='workshop_material' AND source_ref=?`,
          [String(ins.lastID), String(r.id)]);
      }
      if (rows.length) await runAsync(`DELETE FROM workshop_materials`);
      migrated += rows.length;
    }

    if (await hasTable('workshop_expenses')) {
      const rows = await allAsync(`SELECT * FROM workshop_expenses`);
      for (const r of rows) {
        const ins = await runAsync(
          `INSERT INTO workshop_costs (cost_date,cost_type,item_name,qty,unit,unit_price,total_amount,supplier_name,note,created_by)
           VALUES (?,?,?,?,?,?,?,?,?,?)`,
          [clean(r.expense_date) || today(), clean(r.category) || 'متنوع', clean(r.category), 0, '', 0,
            roundMoney(num(r.amount)), '', clean(r.note), clean(r.created_by)]);
        await runAsync(`UPDATE workshop_cash_ledger SET source_type='workshop_cost', source_ref=?, entry_kind='cost' WHERE source_type='workshop_expense' AND source_ref=?`,
          [String(ins.lastID), String(r.id)]);
      }
      if (rows.length) await runAsync(`DELETE FROM workshop_expenses`);
      migrated += rows.length;
    }

    // بعد ما المراجع اتغيّرت نعيد بناء الأرصدة الجارية علشان الكشف يفضل مظبوط
    if (migrated) await rebuildWorkshopCashBalances();
  }

  /* ===================== 2) خزنة الورشة ===================== */
  /* ملاحظة مهمة: رصيد خزنة الورشة مسموح يكون بالسالب (عجز) — مفيش أي تحقق
     بيمنع الصرف لو الرصيد مش كفاية. ده مقصود. */
  async function workshopCashBalance() {
    const row = await getAsync(`SELECT COALESCE(SUM(delta),0) bal FROM workshop_cash_ledger`);
    return roundMoney(num(row?.bal));
  }

  async function addWorkshopCashEntry({ kind, amount, date, note = '', sourceType = 'manual', sourceRef = '', isAuto = 0, createdBy = 'system', req = null }) {
    const def = WORKSHOP_CASH_KINDS[kind];
    if (!def) throw new Error('نوع حركة غير معروف في خزنة الورشة');
    const value = roundMoney(Math.abs(num(amount)));
    if (!(value > 0)) return null;
    const delta = roundMoney(def.sign * value);
    const before = await workshopCashBalance();
    const after = roundMoney(before + delta);   // ممكن يطلع سالب عادي
    const writeCash = req ? (sql, params) => tracked(req, sql, params) : runAsync;
    const ins = await writeCash(
      `INSERT INTO workshop_cash_ledger (entry_date,entry_kind,amount,delta,balance_before,balance_after,note,source_type,source_ref,is_auto,created_by)
       VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
      [clean(date) || today(), kind, value, delta, before, after, clean(note), clean(sourceType) || 'manual', clean(sourceRef), isAuto ? 1 : 0, clean(createdBy)]);
    return ins.lastID;
  }

  async function deleteWorkshopCashBySource(sourceType, sourceRef) {
    await runAsync(`DELETE FROM workshop_cash_ledger WHERE source_type=? AND source_ref=?`, [clean(sourceType), String(sourceRef)]);
    await rebuildWorkshopCashBalances();
  }

  /* إعادة بناء الأرصدة الجارية بالترتيب الزمني — بيتنادى بعد أي حذف أو تعديل. */
  async function rebuildWorkshopCashBalances() {
    const rows = await allAsync(`SELECT id, delta FROM workshop_cash_ledger ORDER BY date(entry_date) ASC, id ASC`);
    let running = 0;
    for (const row of rows) {
      const before = roundMoney(running);
      running = roundMoney(running + num(row.delta));
      await runAsync(`UPDATE workshop_cash_ledger SET balance_before=?, balance_after=? WHERE id=?`, [before, running, row.id]);
    }
    return roundMoney(running);
  }

  /* ===================== 3) حسابات الصنايعي ===================== */
  function periodWhere(field, from, to, params) {
    let sql = '';
    if (clean(from)) { sql += ` AND date(${field}) >= date(?)`; params.push(clean(from)); }
    if (clean(to)) { sql += ` AND date(${field}) <= date(?)`; params.push(clean(to)); }
    return sql;
  }

  async function workerTotals(workerId, { from = '', to = '' } = {}) {
    const p1 = [workerId]; const w1 = periodWhere('work_date', from, to, p1);
    const earnedRow = await getAsync(
      `SELECT COALESCE(SUM(amount),0) earned,
              COALESCE(SUM(CASE WHEN COALESCE(entry_kind,'work')='work' AND pay_type<>'hourly' THEN day_fraction ELSE 0 END),0) days,
              COALESCE(SUM(CASE WHEN COALESCE(entry_kind,'work')='work' AND pay_type='hourly' THEN hours ELSE 0 END),0) hours,
              COALESCE(SUM(CASE WHEN COALESCE(entry_kind,'work')='piece' THEN piece_qty ELSE 0 END),0) pieces,
              COALESCE(SUM(CASE WHEN COALESCE(entry_kind,'work')='handle' THEN piece_qty ELSE 0 END),0) handles
       FROM workshop_attendance WHERE worker_id=?${w1}`, p1);
    const p2 = [workerId]; const w2 = periodWhere('advance_date', from, to, p2);
    const advRow = await getAsync(`SELECT COALESCE(SUM(amount),0) adv FROM workshop_advances WHERE worker_id=?${w2}`, p2);
    const p3 = [workerId]; const w3 = periodWhere('payout_date', from, to, p3);
    const payRow = await getAsync(`SELECT COALESCE(SUM(net_amount),0) paid FROM workshop_payouts WHERE worker_id=?${w3}`, p3);
    const p4 = [workerId]; const w4 = periodWhere('ded_date', from, to, p4);
    const dedRow = await getAsync(
      `SELECT COALESCE(SUM(amount),0) ded, COALESCE(SUM(CASE WHEN mode='hours' THEN hours ELSE 0 END),0) ded_hours
       FROM workshop_deductions WHERE worker_id=?${w4}`, p4);
    const earned = roundMoney(num(earnedRow?.earned));
    const advances = roundMoney(num(advRow?.adv));
    const paid = roundMoney(num(payRow?.paid));
    const deductions = roundMoney(num(dedRow?.ded));
    return {
      earned, advances, paid, deductions,
      days: roundMoney(num(earnedRow?.days)),
      hours: roundMoney(num(earnedRow?.hours)),
      pieces: roundMoney(num(earnedRow?.pieces)),
      handles: roundMoney(num(earnedRow?.handles)),
      deduction_hours: roundMoney(num(dedRow?.ded_hours)),
      // المستحق = اللي كسبه ناقص الخصومات والسلف والقبض
      balance: roundMoney(earned - deductions - advances - paid),
    };
  }

  /* ===================== 4) الصلاحيات ===================== */
  const canView = requireAnyPerm('perm_view_workshop', 'perm_manage_workshop');
  const canManage = requirePerm('perm_manage_workshop');
  // v10.20: صلاحيات مفصّلة — مين يخصم، مين يسجّل سلفة، مين يعتمد كشف الأسبوع
  const canDeduct = requireAnyPerm('perm_workshop_deductions', 'perm_manage_workshop');
  const canAdvance = requireAnyPerm('perm_workshop_advances', 'perm_manage_workshop_payouts', 'perm_manage_workshop');
  const canApprove = requireAnyPerm('perm_workshop_approve', 'perm_manage_workshop_payouts', 'perm_manage_workshop');
  const canPay = canApprove;
  const canCapital = requireAnyPerm('perm_manage_workshop_capital', 'perm_manage_workshop');
  const canHistory = requireAnyPerm('perm_view_workshop_totals', 'perm_manage_workshop');
  const canWages = requireAnyPerm('perm_view_workshop_totals','perm_manage_workshop','perm_workshop_approve','perm_manage_workshop_payouts');
  const canWorkers = requireAnyPerm('perm_workshop_workers','perm_manage_workshop');
  const canWorkersDelete = requireAnyPerm('perm_workshop_workers_delete','perm_workshop_workers','perm_manage_workshop');
  const canAttendance = requireAnyPerm('perm_workshop_attendance','perm_manage_workshop');
  const canAttendanceDelete = requireAnyPerm('perm_workshop_attendance_delete','perm_workshop_attendance','perm_manage_workshop');
  const canOutput = requireAnyPerm('perm_workshop_output','perm_manage_workshop');
  const canOutputDelete = requireAnyPerm('perm_workshop_output_delete','perm_workshop_output','perm_manage_workshop');
  const canRates = requireAnyPerm('perm_workshop_rates','perm_manage_workshop');
  const canCosts = requireAnyPerm('perm_workshop_costs','perm_manage_workshop');
  const canCostsDelete = requireAnyPerm('perm_workshop_costs_delete','perm_workshop_costs','perm_manage_workshop');
  const canExport = requireAnyPerm('perm_workshop_export','perm_view_workshop_totals','perm_manage_workshop');
  const seesWages = u=>['perm_view_workshop_totals','perm_manage_workshop','perm_workshop_approve','perm_manage_workshop_payouts'].some(p=>hasPerm(u,p));
  const history=makeActivityQueries({ getAsync,allAsync });
  app.get('/workshop-activity', authRequired, canHistory, history.list);
  app.get('/workshop-activity/export', authRequired, canExport, history.exportCsv);
  const books=makeBooksQueries({runAsync,getAsync,allAsync,hasPerm,getCachedSetting,attachDisplayNoForRows,summarizeStoredGroupFinancials,getOrderIdsForDisplayNo});
  app.get('/workshop-books', authRequired, canHistory, books.accounts);
  app.get('/workshop-daily-output', authRequired, canView, books.output);
  app.get('/workshop-output-prices', authRequired, canHistory, books.prices);
  app.get('/workshop-output-order-options', authRequired, canView, books.orderOptions);
  app.post('/save-workshop-daily-output', authRequired, canOutput, books.saveOutput);
  app.delete('/delete-workshop-daily-output/:id', authRequired, canOutputDelete, books.deleteOutput);
  app.post('/save-workshop-output-price', authRequired, canRates, books.savePrice);


  /* ===================== 5) المسارات ===================== */

  app.get('/workshop-dashboard-data', authRequired, canView, async (req, res) => {
    try {
      const from = clean(req.query.from), to = clean(req.query.to);
      const showTotals = hasPerm(req.user, 'perm_view_workshop_totals') || hasPerm(req.user, 'perm_manage_workshop');
      const showWages=seesWages(req.user);
      const wageSafe=(items,fields)=>items.map(row=>{const out={...row};for(const k of fields)out[k]=null;return out;});

      const workers = await allAsync(`SELECT * FROM workshop_workers ORDER BY is_active DESC, name ASC`);

      const pA = []; const wA = periodWhere('work_date', from, to, pA).replace(/^ AND/, ' WHERE');
      const attendance = await allAsync(`SELECT * FROM workshop_attendance${wA} ORDER BY date(work_date) DESC, id DESC LIMIT 800`, pA);
      const pB = []; const wB = periodWhere('advance_date', from, to, pB).replace(/^ AND/, ' WHERE');
      const advances = await allAsync(`SELECT * FROM workshop_advances${wB} ORDER BY date(advance_date) DESC, id DESC LIMIT 500`, pB);
      const pC = []; const wC = periodWhere('payout_date', from, to, pC).replace(/^ AND/, ' WHERE');
      const payouts = await allAsync(`SELECT * FROM workshop_payouts${wC} ORDER BY date(payout_date) DESC, id DESC LIMIT 500`, pC);
      const pX = []; const wX = periodWhere('ded_date', from, to, pX).replace(/^ AND/, ' WHERE');
      const deductions = await allAsync(`SELECT * FROM workshop_deductions${wX} ORDER BY date(ded_date) DESC, id DESC LIMIT 800`, pX);
      const pD = []; const wD = periodWhere('cost_date', from, to, pD).replace(/^ AND/, ' WHERE');
      const costs = await allAsync(`SELECT * FROM workshop_costs${wD} ORDER BY date(cost_date) DESC, id DESC LIMIT 700`, pD);
      const pP = []; const wP = periodWhere('prod_date', from, to, pP).replace(/^ AND/, ' WHERE');
      const production = await allAsync(`SELECT * FROM workshop_production${wP} ORDER BY date(prod_date) DESC, id DESC LIMIT 500`, pP);
      // نفس رقم العرض بتاع صفحة الأوردرات، علشان الورشة متعرضش الـID الخام
      await attachDisplayNoForRows(production, 'order_id');
      const pF = []; const wF = periodWhere('entry_date', from, to, pF).replace(/^ AND/, ' WHERE');
      const cashLog = await allAsync(`SELECT * FROM workshop_cash_ledger${wF} ORDER BY date(entry_date) DESC, id DESC LIMIT 500`, pF);

      // ملخص كل صنايعي: على الفترة + رصيده الكلي (من غير فلتر) علشان المستحق الحقيقي
      const summary = [];
      for (const w of workers) {
        const period = await workerTotals(w.id, { from, to });
        const lifetime = await workerTotals(w.id, {});
        summary.push({
          id: w.id, name: w.name, job_title: w.job_title,
          worker_kind: clean(w.worker_kind) || 'craftsman',
          pay_type: payTypeOf(w.pay_type),
          daily_wage: roundMoney(num(w.daily_wage)),
          hourly_rate: roundMoney(num(w.hourly_rate)),
          handle_rate: roundMoney(num(w.handle_rate)),
          piece_rate: roundMoney(num(w.piece_rate)),
          default_hours: num(w.default_hours, 8),
          phone: w.phone, is_active: num(w.is_active, 1),
          period_days: period.days, period_hours: period.hours,
          period_pieces: period.pieces, period_handles: period.handles,
          period_earned: period.earned, period_advances: period.advances, period_paid: period.paid,
          period_deductions: period.deductions, period_deduction_hours: period.deduction_hours,
          total_earned: lifetime.earned, total_advances: lifetime.advances, total_paid: lifetime.paid,
          total_deductions: lifetime.deductions,
          balance: lifetime.balance,
        });
      }

      const sum = (rows, field) => roundMoney((rows || []).reduce((a, r) => a + num(r[field]), 0));
      const capitalRow = await getAsync(
        `SELECT COALESCE(SUM(CASE WHEN entry_kind='capital_in' THEN amount ELSE 0 END),0) capital_in,
                COALESCE(SUM(CASE WHEN entry_kind='capital_out' THEN amount ELSE 0 END),0) capital_out
         FROM workshop_cash_ledger`);

      const earned = sum(attendance, 'amount');
      const deductionsTotal = sum(deductions, 'amount');
      const costsTotal = sum(costs, 'total_amount');
      const revenue = sum(production, 'total_amount');
      const declaredProfit = sum(production, 'profit_amount');
      const collectedRow = await getAsync(
        `SELECT COALESCE(SUM(total_amount),0) v FROM workshop_production WHERE collected=1${from ? ' AND date(prod_date)>=date(?)' : ''}${to ? ' AND date(prod_date)<=date(?)' : ''}`,
        [from, to].filter(Boolean));
      // تكلفة التشغيل = مستحقات الصنايعية بعد الخصومات + مصروفات الورشة
      const operatingCost = roundMoney(earned - deductionsTotal + costsTotal);

      // تجميع المصروفات حسب البند علشان أعرف الفلوس بتروح فين
      const costsByType = {};
      for (const c of costs) {
        const k = clean(c.cost_type) || 'متنوع';
        costsByType[k] = roundMoney(num(costsByType[k]) + num(c.total_amount));
      }

      const typeRows = await allAsync(`SELECT DISTINCT cost_type t FROM workshop_costs WHERE TRIM(COALESCE(cost_type,''))<>''`);
      const costTypes = Array.from(new Set([...WORKSHOP_DEFAULT_COST_TYPES, ...typeRows.map(r => clean(r.t))])).filter(Boolean);

      const totals = {
        workers_count: workers.filter(w => num(w.is_active, 1) === 1).length,
        workers_all: workers.length,
        workers_daily: workers.filter(w => payTypeOf(w.pay_type) === 'daily' && num(w.is_active, 1) === 1).length,
        workers_hourly: workers.filter(w => payTypeOf(w.pay_type) === 'hourly' && num(w.is_active, 1) === 1).length,
        period_days: roundMoney(summary.reduce((a, s) => a + num(s.period_days), 0)),
        period_hours: roundMoney(summary.reduce((a, s) => a + num(s.period_hours), 0)),
        earned,
        deductions: deductionsTotal,
        deductions_hours: roundMoney(deductions.reduce((a, r) => a + (clean(r.mode) === 'hours' ? num(r.hours) : 0), 0)),
        advances: sum(advances, 'amount'),
        payouts: sum(payouts, 'net_amount'),
        costs: costsTotal,
        costs_by_type: costsByType,
        // تكلفة تشغيل الورشة = مستحقات الصنايعية + المصروفات (السلف مش تكلفة)
        operating_cost: operatingCost,
        production_qty: roundMoney(production.reduce((a, r) => a + num(r.qty), 0)),
        production_jobs: production.length,
        revenue,
        revenue_collected: roundMoney(num(collectedRow?.v)),
        declared_profit: declaredProfit,
        // ربح/خسارة الورشة الحقيقي
        net_profit: roundMoney(revenue - operatingCost),
        cash_out: roundMoney(sum(advances, 'amount') + sum(payouts, 'net_amount') + costsTotal),
        capital_in: roundMoney(num(capitalRow?.capital_in)),
        capital_out: roundMoney(num(capitalRow?.capital_out)),
        cash_balance: await workshopCashBalance(),
        workers_due: roundMoney(summary.reduce((a, s) => a + Math.max(0, num(s.balance)), 0)),
        workers_overpaid: roundMoney(summary.reduce((a, s) => a + Math.min(0, num(s.balance)), 0)),
      };

      const payload = {
        workers: workers.map(stripMeta), summary, attendance: attendance.map(stripMeta), advances: advances.map(stripMeta),
        payouts: payouts.map(stripMeta), deductions: deductions.map(stripMeta), costs: costs.map(stripMeta),
        production: production.map(stripMeta), cash_log: cashLog.map(stripMeta), totals,
        cost_types: costTypes,
        pay_types: PAY_TYPES,
        settings: {
          default_daily_wage: num(getCachedSetting('workshop_default_daily_wage', '0')),
          default_hourly_rate: num(getCachedSetting('workshop_default_hourly_rate', '0')),
          week_start: clean(getCachedSetting('workshop_week_start', 'السبت')),
          payout_cycle: clean(getCachedSetting('workshop_payout_cycle', 'أسبوعي')),
        },
        can: {
          manage: hasPerm(req.user, 'perm_manage_workshop'),
          deduct: hasPerm(req.user, 'perm_workshop_deductions') || hasPerm(req.user, 'perm_manage_workshop'),
          advance: hasPerm(req.user, 'perm_workshop_advances') || hasPerm(req.user, 'perm_manage_workshop_payouts') || hasPerm(req.user, 'perm_manage_workshop'),
          approve: hasPerm(req.user, 'perm_workshop_approve') || hasPerm(req.user, 'perm_manage_workshop_payouts') || hasPerm(req.user, 'perm_manage_workshop'),
          pay: hasPerm(req.user, 'perm_workshop_approve') || hasPerm(req.user, 'perm_manage_workshop_payouts') || hasPerm(req.user, 'perm_manage_workshop'),
          capital: hasPerm(req.user, 'perm_manage_workshop_capital') || hasPerm(req.user, 'perm_manage_workshop'),
          totals: showTotals,
          workers: hasPerm(req.user,'perm_workshop_workers')||hasPerm(req.user,'perm_manage_workshop'),
          workers_delete: hasPerm(req.user,'perm_workshop_workers_delete')||hasPerm(req.user,'perm_workshop_workers')||hasPerm(req.user,'perm_manage_workshop'),
          attendance: hasPerm(req.user,'perm_workshop_attendance')||hasPerm(req.user,'perm_manage_workshop'),
          attendance_delete: hasPerm(req.user,'perm_workshop_attendance_delete')||hasPerm(req.user,'perm_workshop_attendance')||hasPerm(req.user,'perm_manage_workshop'),
          costs: hasPerm(req.user,'perm_workshop_costs')||hasPerm(req.user,'perm_manage_workshop'),
          costs_delete: hasPerm(req.user,'perm_workshop_costs_delete')||hasPerm(req.user,'perm_workshop_costs')||hasPerm(req.user,'perm_manage_workshop'),
          output: hasPerm(req.user,'perm_workshop_output')||hasPerm(req.user,'perm_manage_workshop'),
          output_delete: hasPerm(req.user,'perm_workshop_output_delete')||hasPerm(req.user,'perm_workshop_output')||hasPerm(req.user,'perm_manage_workshop'),
          rates: hasPerm(req.user,'perm_workshop_rates')||hasPerm(req.user,'perm_manage_workshop'),
          export: hasPerm(req.user,'perm_workshop_export')||hasPerm(req.user,'perm_view_workshop_totals')||hasPerm(req.user,'perm_manage_workshop'),
          wages: showWages,
        },
      };
      if(!showWages){
        const workerRates=['hourly_rate','daily_wage','handle_rate','piece_rate'];
        payload.workers=wageSafe(payload.workers,workerRates);
        payload.summary=wageSafe(payload.summary,[...workerRates,'period_earned','period_paid','total_earned','total_paid','balance']);
        payload.attendance=wageSafe(payload.attendance,['hourly_rate','daily_wage','piece_rate','fixed_amount','amount','extra_amount','deduction_amount']);
        payload.payouts=[];
        payload.deductions=wageSafe(payload.deductions,['rate']);
      }
      if(!showTotals){
        payload.costs=[];payload.cash_log=[];
        payload.production=wageSafe(payload.production,['unit_price','total_amount','cost_amount','profit_amount']);
      }
      if (!showTotals) {
        payload.totals = { ...payload.totals, costs_by_type: {} };
        for (const k of ['earned', 'advances', 'payouts', 'costs', 'operating_cost', 'revenue', 'revenue_collected',
          'declared_profit', 'net_profit', 'cash_out', 'capital_in', 'capital_out', 'cash_balance',
          'workers_due', 'workers_overpaid']) payload.totals[k] = 0;
      }
      res.json(payload);
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- الصنايعية ---------- */
  app.post('/save-workshop-worker', authRequired, canWorkers, async (req, res) => {
    try {
      const id = num(req.body?.id);
      // تعديل جزئي: أي حقل مش مبعوت بيفضل زي ما هو، بدل ما يتمسح بصفر.
      const current = id ? await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [id]) : null;
      if (id && !current) return res.status(404).json({ error: 'الصنايعي غير موجود' });
      const pick = (value, fallback) => (value === undefined || value === null) ? fallback : value;
      const name = clean(pick(req.body?.name, current?.name));
      if (!name) return res.status(400).json({ error: 'اكتب اسم الصنايعي' });
      const dup = await getAsync(`SELECT id FROM workshop_workers WHERE LOWER(name)=LOWER(?) AND id<>?`, [name, id]);
      if (dup) return res.status(400).json({ error: 'في صنايعي بنفس الاسم' });
      const payType = payTypeOf(pick(req.body?.pay_type, current?.pay_type));
      const dailyWage = roundMoney(num(pick(req.body?.daily_wage, current?.daily_wage)));
      const hourlyRate = roundMoney(num(pick(req.body?.hourly_rate, current?.hourly_rate)));
      const workerKind = clean(pick(req.body?.worker_kind, current?.worker_kind)) === 'handle_mounter' ? 'handle_mounter' : 'craftsman';
      const handleRate = roundMoney(num(pick(req.body?.handle_rate, current?.handle_rate)));
      const pieceRate = roundMoney(num(pick(req.body?.piece_rate, current?.piece_rate)));
      // الأسعار مسموح تبدأ بصفر: محمد بيبعت سعر الساعة لكل واحد بعدين ويسجله من الصفحة.
      const vals = [name, clean(pick(req.body?.phone, current?.phone)), clean(pick(req.body?.national_id, current?.national_id)), clean(pick(req.body?.job_title, current?.job_title)),
        payType, dailyWage, hourlyRate, num(pick(req.body?.default_hours, current?.default_hours), 8),
        clean(pick(req.body?.start_date, current?.start_date)) || today(), num(pick(req.body?.is_active, current ? num(current.is_active,1) : 1), 1) ? 1 : 0, clean(pick(req.body?.notes, current?.notes)),
        workerKind, handleRate, pieceRate];
      if (id) {
        const updated = await tracked(req, `UPDATE workshop_workers SET name=?,phone=?,national_id=?,job_title=?,pay_type=?,daily_wage=?,hourly_rate=?,default_hours=?,start_date=?,is_active=?,notes=?,worker_kind=?,handle_rate=?,piece_rate=? WHERE id=?`, [...vals, id]);
        if (!updated.changes) return res.status(404).json({ error: 'الصنايعي غير موجود' });
        await runAsync(`UPDATE workshop_attendance SET worker_name=? WHERE worker_id=?`, [name, id]);
        await runAsync(`UPDATE workshop_advances SET worker_name=? WHERE worker_id=?`, [name, id]);
        await runAsync(`UPDATE workshop_payouts SET worker_name=? WHERE worker_id=?`, [name, id]);
        await recordAudit({ req, action: 'save-workshop-worker', entity_type: 'workshop_worker', entity_id: id, details: `تعديل صنايعي: ${name}` });
        return res.json({ success: true, id });
      }
      const ins = await tracked(req, `INSERT INTO workshop_workers (name,phone,national_id,job_title,pay_type,daily_wage,hourly_rate,default_hours,start_date,is_active,notes,worker_kind,handle_rate,piece_rate,created_by) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, [...vals, actorName(req)]);
      await recordAudit({ req, action: 'save-workshop-worker', entity_type: 'workshop_worker', entity_id: ins.lastID, details: `إضافة صنايعي: ${name} (${PAY_TYPES[payType]})` });
      res.json({ success: true, id: ins.lastID });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-worker/:id', authRequired, canWorkersDelete, async (req, res) => {
    try {
      const id = num(req.params.id);
      const used = await getAsync(
        `SELECT (SELECT COUNT(*) FROM workshop_attendance WHERE worker_id=?) a,
                (SELECT COUNT(*) FROM workshop_advances WHERE worker_id=?) b,
                (SELECT COUNT(*) FROM workshop_payouts WHERE worker_id=?) c`, [id, id, id]);
      if (num(used?.a) + num(used?.b) + num(used?.c) > 0)
        return res.status(400).json({ error: 'مينفعش تحذف الصنايعي لأن له حركات مسجلة. وقّفه من التعديل بدل الحذف.' });
      await tracked(req, `DELETE FROM workshop_workers WHERE id=?`, [id]);
      await recordAudit({ req, action: 'delete-workshop-worker', entity_type: 'workshop_worker', entity_id: id, details: 'حذف صنايعي' });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- الحضور / اليومية أو الساعات ---------- */
  function computeAttendanceAmount({ payType, fraction, wage, hours, rate, extra, deduction }) {
    const base = payType === 'hourly'
      ? roundMoney(num(rate) * num(hours))
      : roundMoney(num(wage) * num(fraction));
    return roundMoney(Math.max(0, base + num(extra) - num(deduction)));
  }

  async function upsertAttendance(req, row, { validateOnly = false } = {}) {
    const workerId = num(row?.worker_id);
    const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [workerId]);
    if (!worker) throw new Error('اختار صنايعي صحيح');
    const workDate = clean(row?.work_date) || today();
    const entryKind = ['piece', 'handle'].includes(clean(row?.entry_kind)) ? clean(row.entry_kind) : 'work';

    /* ---- مقاولة أو تركيب يد: كمية × سعر، مفيش ساعات ولا يومية ---- */
    if (entryKind !== 'work') {
      const qty = Number(row?.piece_qty ?? row?.qty);
      if (!Number.isSafeInteger(qty) || qty <= 0 || qty > 100000000) throw new Error(entryKind === 'handle' ? 'اكتب عدد اليد' : 'اكتب الكمية');
      const fixed = entryKind==='piece' && row?.fixed_amount!==undefined && row.fixed_amount!==null && clean(row.fixed_amount)!=='' ? Number(row.fixed_amount) : null;
      if (fixed!==null && (!Number.isFinite(fixed)||fixed<=0||fixed>100000000)) throw new Error('اكتب مبلغ المقاولة أكبر من صفر');
      const rate = fixed===null?roundMoney(num(row?.piece_rate ?? row?.rate)):Math.round(fixed/qty*1000000)/1000000;
      if (fixed===null && !(rate > 0)) throw new Error(entryKind === 'handle' ? 'اكتب سعر الألف يد' : 'اكتب مبلغ المقاولة');
      const amount = roundMoney(fixed??(entryKind === 'handle' ? (qty / 1000) * rate : qty * rate));
      if(!Number.isFinite(amount)||amount<=0||amount>100000000) throw new Error('المبلغ خارج الحد المسموح');
      if (validateOnly) return;
      const note = clean(row?.note), size=entryKind==='piece'?clean(row?.size_note).slice(0,180):'';
      const editId = num(row?.id);
      if (editId) {
        const updated=await tracked(req, `UPDATE workshop_attendance SET worker_id=?,worker_name=?,work_date=?,amount=?,note=?,piece_qty=?,piece_rate=?,fixed_amount=?,size_note=? WHERE id=? AND entry_kind=?`,
          [workerId, worker.name, workDate, amount, note, qty, rate, fixed, size, editId, entryKind]);
        if(!updated.changes)throw new Error('سطر الشغل مش موجود');
        return { id: editId, updated: true, amount };
      }
      const ins = await tracked(req,
        `INSERT INTO workshop_attendance (worker_id,worker_name,work_date,pay_type,day_fraction,daily_wage,hours,hourly_rate,amount,extra_amount,deduction_amount,note,entry_kind,piece_qty,piece_rate,fixed_amount,size_note,created_by)
         VALUES (?,?,?,'piece',0,0,0,0,?,0,0,?,?,?,?,?,?,?)`,
        [workerId, worker.name, workDate, amount, note, entryKind, qty, rate,fixed,size, actorName(req)]);
      return { id: ins.lastID, updated: false, amount };
    }

    // نظام الحساب بيتاخد من ملف الصنايعي، إلا لو الصف بعت نظام مختلف صراحةً
    const payType = clean(row?.pay_type) ? payTypeOf(row.pay_type) : payTypeOf(worker.pay_type);

    const given = (v) => !(v === undefined || v === null || clean(v) === '');
    const fraction = payType === 'hourly' ? 0 : Math.max(0, num(row?.day_fraction, 1));
    // الساعات لازم تكون رقم معقول: اليوم ٢٤ ساعة، وأي رقم برّه المدى بيتقفل.
    const rawHours = num(row?.hours, num(worker.default_hours, 8));
    if (payType === 'hourly' && (!Number.isFinite(rawHours) || rawHours < 0 || rawHours > 24)) throw new Error('الساعات لازم تكون بين 0 و 24');
    const hours = payType === 'hourly' ? Math.max(0, rawHours) : 0;
    const wage = payType === 'hourly' ? 0
      : (given(row?.daily_wage) ? roundMoney(num(row.daily_wage)) : roundMoney(num(worker.daily_wage)));
    const rate = payType === 'hourly'
      ? (given(row?.hourly_rate) ? roundMoney(num(row.hourly_rate)) : roundMoney(num(worker.hourly_rate)))
      : 0;
    const extra = roundMoney(num(row?.extra_amount));
    // الخصم بقى ليه جدول لوحده من v10.20 — بنقبل القديم هنا للتوافق بس
    const deduction = roundMoney(num(row?.deduction_amount));
    const amount = computeAttendanceAmount({ payType, fraction, wage, hours, rate, extra, deduction });

    if (validateOnly) return;
    const existing = await getAsync(`SELECT id FROM workshop_attendance WHERE worker_id=? AND work_date=? AND COALESCE(entry_kind,'work')='work'`, [workerId, workDate]);
    if (existing) {
      await tracked(req, `UPDATE workshop_attendance SET worker_name=?,pay_type=?,day_fraction=?,daily_wage=?,hours=?,hourly_rate=?,amount=?,extra_amount=?,deduction_amount=?,note=? WHERE id=?`,
        [worker.name, payType, fraction, wage, hours, rate, amount, extra, deduction, clean(row?.note), existing.id]);
      return { id: existing.id, updated: true, amount };
    }
    const ins = await tracked(req,
      `INSERT INTO workshop_attendance (worker_id,worker_name,work_date,pay_type,day_fraction,daily_wage,hours,hourly_rate,amount,extra_amount,deduction_amount,note,entry_kind,created_by)
       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'work',?)`,
      [workerId, worker.name, workDate, payType, fraction, wage, hours, rate, amount, extra, deduction, clean(row?.note), actorName(req)]);
    return { id: ins.lastID, updated: false, amount };
  }

  app.post('/save-workshop-attendance', authRequired, canAttendance, async (req, res) => {
    try {
      const rows = Array.isArray(req.body?.rows) ? req.body.rows : [req.body];
      // راجع الشيت بالكامل قبل أي حذف أو حفظ، عشان صف غلط ما يسيبش باقي الشيت محفوظ جزئيًا.
      if (rows.length > 1) {
        for (const row of rows) {
          if (num(row?.worker_id) && num(row?.absent) !== 1) await upsertAttendance(req, row, { validateOnly:true });
        }
      }
      const out = [];
      for (const row of rows) {
        if (!num(row?.worker_id)) continue;
        if (num(row?.absent) === 1) {   // غياب الشيت يخص اليومية فقط، مش المقاولة أو تركيب اليد.
          await tracked(req, `DELETE FROM workshop_attendance WHERE worker_id=? AND work_date=? AND COALESCE(entry_kind,'work')='work'`, [num(row.worker_id), clean(row?.work_date) || today()]);
          continue;
        }
        out.push(await upsertAttendance(req, row));
      }
      await recordAudit({ req, action: 'save-workshop-attendance', entity_type: 'workshop_attendance', entity_id: 0, details: `تسجيل يومية لـ ${out.length} صنايعي` });
      res.json({ success: true, saved: out.length, rows: out });
    } catch (e) {
      // أخطاء المدخلات (ساعات غلط، صنايعي غلط) بترجع 400 مش 500: دي مش أعطال سيرفر.
      const msg = String(e && e.message || 'تعذر حفظ اليومية');
      res.status(400).json({ error: msg });
    }
  });

  // تعديل سطر يومية واحد بالـ id (مش بالـ worker+date زي الحفظ الجماعي)،
  // عشان التعديل من سجل الشغل يبقى في مكانه على نفس السطر.
  app.post('/update-workshop-attendance/:id', authRequired, canAttendance, async (req, res) => {
    try {
      const id = num(req.params.id);
      const row = await getAsync(`SELECT * FROM workshop_attendance WHERE id=?`, [id]);
      if (!row) return res.status(404).json({ error: 'السطر مش موجود' });
      if (String(row.entry_kind || 'work') !== 'work') return res.status(400).json({ error: 'عدّل المقاولة أو تركيب اليد من القسم الخاص بيه' });
      const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [num(row.worker_id)]);

      const b = req.body || {};
      const given = v => !(v === undefined || v === null || clean(v) === '');
      const payType = given(b.pay_type) ? payTypeOf(b.pay_type) : payTypeOf(row.pay_type);
      const workDate = given(b.work_date) ? clean(b.work_date) : clean(row.work_date);

      // لو النظام اتغيّر، بناخد القيمة الافتراضية من ملف الصنايعي بدل ما نسيبها صفر.
      const fraction = payType === 'hourly' ? 0
        : Math.max(0, given(b.day_fraction) ? num(b.day_fraction) : (num(row.day_fraction) || 1));
      const editHours = num(given(b.hours) ? b.hours : (num(row.hours) || num(worker?.default_hours, 8)));
      if (payType === 'hourly' && (!Number.isFinite(editHours) || editHours < 0 || editHours > 24)) return res.status(400).json({ error:'الساعات لازم تكون بين 0 و 24' });
      const hours = payType === 'hourly' ? Math.max(0, editHours) : 0;
      const wage = payType === 'hourly' ? 0
        : roundMoney(given(b.daily_wage) ? num(b.daily_wage) : (num(row.daily_wage) || num(worker?.daily_wage)));
      const rate = payType === 'hourly'
        ? roundMoney(given(b.hourly_rate) ? num(b.hourly_rate) : (num(row.hourly_rate) || num(worker?.hourly_rate)))
        : 0;
      const extra = roundMoney(given(b.extra_amount) ? num(b.extra_amount) : num(row.extra_amount));
      const deduction = roundMoney(given(b.deduction_amount) ? num(b.deduction_amount) : num(row.deduction_amount));
      const note = b.note === undefined ? clean(row.note) : clean(b.note);
      const amount = computeAttendanceAmount({ payType, fraction, wage, hours, rate, extra, deduction });

      // ممكن يبقى في مقاولة في نفس اليوم، لكن اليومية ما ينفعش تتكرر.
      if (workDate !== clean(row.work_date)) {
        const clash = await getAsync(`SELECT id FROM workshop_attendance WHERE worker_id=? AND work_date=? AND id<>? AND COALESCE(entry_kind,'work')='work'`, [num(row.worker_id), workDate, id]);
        if (clash) return res.status(409).json({ error: `${row.worker_name} عنده يومية مسجلة بالفعل في ${workDate}` });
      }

      await tracked(req, `UPDATE workshop_attendance SET work_date=?,pay_type=?,day_fraction=?,daily_wage=?,hours=?,hourly_rate=?,amount=?,extra_amount=?,deduction_amount=?,note=? WHERE id=?`,
        [workDate, payType, fraction, wage, hours, rate, amount, extra, deduction, note, id]);

      const changes = [];
      if (clean(row.work_date) !== workDate) changes.push(`التاريخ ${row.work_date} ← ${workDate}`);
      if (payTypeOf(row.pay_type) !== payType) changes.push(`النظام ${payTypeOf(row.pay_type) === 'hourly' ? 'بالساعة' : 'باليومية'} ← ${payType === 'hourly' ? 'بالساعة' : 'باليومية'}`);
      if (roundMoney(num(row.amount)) !== amount) changes.push(`المستحق ${roundMoney(num(row.amount))} ← ${amount}`);
      await recordAudit({ req, action: 'update-workshop-attendance', entity_type: 'workshop_attendance', entity_id: id,
        details: `تعديل يومية ${row.worker_name}${changes.length ? ' | ' + changes.join(' | ') : ''}` });

      const updated = await getAsync(`SELECT * FROM workshop_attendance WHERE id=?`, [id]);
      res.json({ success: true, row: stripMeta(updated), amount });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-attendance/:id', authRequired, canAttendanceDelete, async (req, res) => {
    try {
      const id = num(req.params.id);
      await tracked(req, `DELETE FROM workshop_attendance WHERE id=?`, [id]);
      await recordAudit({ req, action: 'delete-workshop-attendance', entity_type: 'workshop_attendance', entity_id: id, details: 'حذف يومية' });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- مقاولة / تركيب يد ---------- */
  app.post('/save-workshop-work-entry', authRequired, canAttendance, async (req, res) => {
    try {
      const entryKind = clean(req.body?.entry_kind) === 'handle' ? 'handle' : 'piece';
      const out = await upsertAttendance(req, { ...req.body, entry_kind: entryKind });
      await recordAudit({ req, action: 'save-workshop-work-entry', entity_type: 'workshop_attendance', entity_id: out.id,
        details: `${entryKind === 'handle' ? 'تركيب يد' : 'مقاولة'} بقيمة ${out.amount}` });
      res.json({ success: true, ...out });
    } catch (e) { res.status(400).json({ error: e.message }); }
  });

  /* ---------- الخصومات (بالساعات أو بالفلوس) ---------- */
  app.post('/save-workshop-deduction', authRequired, canDeduct, async (req, res) => {
    try {
      const id = num(req.body?.id);
      const workerId = num(req.body?.worker_id);
      const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [workerId]);
      if (!worker) return res.status(400).json({ error: 'اختار الصنايعي' });
      const mode = clean(req.body?.mode) === 'hours' ? 'hours' : 'money';
      const reason = clean(req.body?.reason);
      if (!reason) return res.status(400).json({ error: 'اكتب سبب الخصم — كل خصم لازم يكون ليه سبب مسجل' });
      const dedDate = clean(req.body?.ded_date) || today();
      let hours = 0; let rate = 0; let amount = roundMoney(num(req.body?.amount));
      if (mode === 'hours') {
        hours = Math.max(0, num(req.body?.hours));
        if (!(hours > 0)) return res.status(400).json({ error: 'اكتب عدد الساعات المخصومة' });
        rate = roundMoney(num(worker.hourly_rate) || (num(worker.daily_wage) / (num(worker.default_hours, 8) || 8)));
        amount = roundMoney(hours * rate);
        if (!(amount > 0)) return res.status(400).json({ error: 'سعر ساعة الصنايعي لسه مش متسجل — سجّله من تبويب الصنايعية، أو سجّل الخصم بالفلوس' });
      } else if (!(amount > 0)) return res.status(400).json({ error: 'اكتب مبلغ الخصم' });

      if (id) {
        await tracked(req, `UPDATE workshop_deductions SET worker_id=?,worker_name=?,ded_date=?,mode=?,hours=?,rate=?,amount=?,reason=? WHERE id=?`,
          [workerId, worker.name, dedDate, mode, hours, rate, amount, reason, id]);
        await recordAudit({ req, action: 'save-workshop-deduction', entity_type: 'workshop_deduction', entity_id: id, details: `تعديل خصم ${worker.name}: ${amount}` });
        return res.json({ success: true, id, amount });
      }
      const ins = await tracked(req, `INSERT INTO workshop_deductions (worker_id,worker_name,ded_date,mode,hours,rate,amount,reason,source,created_by)
        VALUES (?,?,?,?,?,?,?,?,'manual',?)`, [workerId, worker.name, dedDate, mode, hours, rate, amount, reason, actorName(req)]);
      await recordAudit({ req, action: 'save-workshop-deduction', entity_type: 'workshop_deduction', entity_id: ins.lastID, details: `خصم ${worker.name}: ${amount} — ${reason}` });
      res.json({ success: true, id: ins.lastID, amount });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-deduction/:id', authRequired, canDeduct, async (req, res) => {
    try {
      const id = num(req.params.id);
      await tracked(req, `DELETE FROM workshop_deductions WHERE id=?`, [id]);
      await recordAudit({ req, action: 'delete-workshop-deduction', entity_type: 'workshop_deduction', entity_id: id, details: 'حذف خصم' });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- اعتماد كشف الأسبوع ---------- */
  app.post('/approve-workshop-week', authRequired, canApprove, async (req, res) => {
    try {
      const workerId = num(req.body?.worker_id);
      const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [workerId]);
      if (!worker) return res.status(400).json({ error: 'اختار الصنايعي' });
      const from = clean(req.body?.week_from), to = clean(req.body?.week_to);
      if (!from || !to) return res.status(400).json({ error: 'اختار بداية ونهاية الأسبوع' });
      const totals = await workerTotals(workerId, { from, to });
      const snapshot = JSON.stringify({ ...totals, approved_from: from, approved_to: to });
      await tracked(req, `INSERT INTO workshop_week_approvals (worker_id,worker_name,week_from,week_to,status,totals_json,note,approved_by)
        VALUES (?,?,?,?, 'approved', ?, ?, ?)
        ON CONFLICT(worker_id, week_from, week_to) DO UPDATE SET status='approved', totals_json=excluded.totals_json, note=excluded.note, approved_by=excluded.approved_by, approved_at=CURRENT_TIMESTAMP`,
        [workerId, worker.name, from, to, snapshot, clean(req.body?.note), actorName(req)]);
      await recordAudit({ req, action: 'approve-workshop-week', entity_type: 'workshop_worker', entity_id: workerId,
        details: `اعتماد كشف ${worker.name} من ${from} إلى ${to} — صافي ${totals.balance}` });
      res.json({ success: true, totals });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post('/unapprove-workshop-week', authRequired, canApprove, async (req, res) => {
    try {
      const workerId = num(req.body?.worker_id);
      const from = clean(req.body?.week_from), to = clean(req.body?.week_to);
      await tracked(req, `DELETE FROM workshop_week_approvals WHERE worker_id=? AND week_from=? AND week_to=?`, [workerId, from, to]);
      await recordAudit({ req, action: 'unapprove-workshop-week', entity_type: 'workshop_worker', entity_id: workerId, details: `إلغاء اعتماد كشف ${from} → ${to}` });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- السلف ---------- */
  app.post('/save-workshop-advance', authRequired, canAdvance, async (req, res) => {
    try {
      const id = num(req.body?.id);
      const workerId = num(req.body?.worker_id);
      const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [workerId]);
      if (!worker) return res.status(400).json({ error: 'اختار صنايعي صحيح' });
      const amount = roundMoney(num(req.body?.amount));
      if (!(amount > 0)) return res.status(400).json({ error: 'اكتب مبلغ السلفة' });
      if (!Number.isFinite(amount) || amount > 100000000) return res.status(400).json({ error: 'المبلغ أكبر من الحد المسموح' });
      const date = clean(req.body?.advance_date) || today();
      const note = clean(req.body?.note);
      if (id) {
        await tracked(req, `UPDATE workshop_advances SET worker_id=?,worker_name=?,advance_date=?,amount=?,note=? WHERE id=?`, [workerId, worker.name, date, amount, note, id]);
        await deleteWorkshopCashBySource('workshop_advance', id);
        await addWorkshopCashEntry({ kind: 'advance', amount, date, note: `سلفة ${worker.name}${note ? ' — ' + note : ''}`, sourceType: 'workshop_advance', sourceRef: id, isAuto: 1, createdBy: actorName(req) });
        await rebuildWorkshopCashBalances();
        await recordAudit({ req, action: 'save-workshop-advance', entity_type: 'workshop_advance', entity_id: id, details: `تعديل سلفة ${worker.name}: ${amount}` });
        return res.json({ success: true, id });
      }
      const ins = await tracked(req, `INSERT INTO workshop_advances (worker_id,worker_name,advance_date,amount,note,created_by) VALUES (?,?,?,?,?,?)`, [workerId, worker.name, date, amount, note, actorName(req)]);
      await addWorkshopCashEntry({ kind: 'advance', amount, date, note: `سلفة ${worker.name}${note ? ' — ' + note : ''}`, sourceType: 'workshop_advance', sourceRef: ins.lastID, isAuto: 1, createdBy: actorName(req) });
      await rebuildWorkshopCashBalances();
      await recordAudit({ req, action: 'save-workshop-advance', entity_type: 'workshop_advance', entity_id: ins.lastID, details: `سلفة ${worker.name}: ${amount}` });
      res.json({ success: true, id: ins.lastID });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-advance/:id', authRequired, canAdvance, async (req, res) => {
    try {
      const id = num(req.params.id);
      await tracked(req, `DELETE FROM workshop_advances WHERE id=?`, [id]);
      await deleteWorkshopCashBySource('workshop_advance', id);
      await recordAudit({ req, action: 'delete-workshop-advance', entity_type: 'workshop_advance', entity_id: id, details: 'حذف سلفة' });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- القبض ---------- */
  app.get('/workshop-payout-suggestion', authRequired, canPay, async (req, res) => {
    try {
      const workerId = num(req.query.worker_id);
      const from = clean(req.query.from), to = clean(req.query.to);
      const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [workerId]);
      if (!worker) return res.status(400).json({ error: 'اختار صنايعي صحيح' });
      const period = await workerTotals(workerId, { from, to });
      const lifetime = await workerTotals(workerId, {});
      res.json({
        worker: {
          id: worker.id, name: worker.name,
          pay_type: payTypeOf(worker.pay_type),
          pay_type_label: PAY_TYPES[payTypeOf(worker.pay_type)],
          daily_wage: roundMoney(num(worker.daily_wage)),
          hourly_rate: roundMoney(num(worker.hourly_rate)),
        },
        period_from: from, period_to: to,
        earned: period.earned, advances: period.advances, deductions: period.deductions,
        days: period.days, hours: period.hours, already_paid: period.paid,
        suggested_net: roundMoney(Math.max(0, period.balance)),
        lifetime_balance: lifetime.balance,
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post('/save-workshop-payout', authRequired, canPay, async (req, res) => {
    try {
      const id = num(req.body?.id);
      const workerId = num(req.body?.worker_id);
      const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [workerId]);
      if (!worker) return res.status(400).json({ error: 'اختار صنايعي صحيح' });
      const from = clean(req.body?.period_from), to = clean(req.body?.period_to);
      const earned = roundMoney(num(req.body?.earned_amount));
      const advancesAmount = roundMoney(num(req.body?.advances_amount));
      const bonus = roundMoney(num(req.body?.bonus_amount));
      const deduction = roundMoney(num(req.body?.deduction_amount));
      let net = roundMoney(num(req.body?.net_amount));
      if (req.body?.net_amount == null || clean(req.body.net_amount) === '') net = roundMoney(Math.max(0, earned - advancesAmount + bonus - deduction));
      if (!(net > 0)) return res.status(400).json({ error: 'صافي المقبوض لازم يكون أكبر من صفر' });
      const date = clean(req.body?.payout_date) || today();
      const note = clean(req.body?.note);
      const vals = [workerId, worker.name, from, to, date, earned, advancesAmount, bonus, deduction, net, note];
      if (id) {
        await tracked(req, `UPDATE workshop_payouts SET worker_id=?,worker_name=?,period_from=?,period_to=?,payout_date=?,earned_amount=?,advances_amount=?,bonus_amount=?,deduction_amount=?,net_amount=?,note=? WHERE id=?`, [...vals, id]);
        await deleteWorkshopCashBySource('workshop_payout', id);
        await addWorkshopCashEntry({ kind: 'payout', amount: net, date, note: `قبض ${worker.name}`, sourceType: 'workshop_payout', sourceRef: id, isAuto: 1, createdBy: actorName(req) });
        await rebuildWorkshopCashBalances();
        await recordAudit({ req, action: 'save-workshop-payout', entity_type: 'workshop_payout', entity_id: id, details: `تعديل قبض ${worker.name}: ${net}` });
        return res.json({ success: true, id });
      }
      const ins = await tracked(req, `INSERT INTO workshop_payouts (worker_id,worker_name,period_from,period_to,payout_date,earned_amount,advances_amount,bonus_amount,deduction_amount,net_amount,note,created_by) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`, [...vals, actorName(req)]);
      await addWorkshopCashEntry({ kind: 'payout', amount: net, date, note: `قبض ${worker.name}`, sourceType: 'workshop_payout', sourceRef: ins.lastID, isAuto: 1, createdBy: actorName(req) });
      await rebuildWorkshopCashBalances();
      await recordAudit({ req, action: 'save-workshop-payout', entity_type: 'workshop_payout', entity_id: ins.lastID, details: `قبض ${worker.name}: ${net}` });
      res.json({ success: true, id: ins.lastID });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-payout/:id', authRequired, canPay, async (req, res) => {
    try {
      const id = num(req.params.id);
      await tracked(req, `DELETE FROM workshop_payouts WHERE id=?`, [id]);
      await deleteWorkshopCashBySource('workshop_payout', id);
      await recordAudit({ req, action: 'delete-workshop-payout', entity_type: 'workshop_payout', entity_id: id, details: 'حذف قبض' });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- مصروفات الورشة (خامات + مصاريف في حاجة واحدة) ---------- */
  async function saveCostRow(req, body) {
    const id = num(body?.id);
    const costType = clean(body?.cost_type) || clean(body?.category) || 'متنوع';
    if (!costType) throw new Error('اختار البند');
    const itemName = clean(body?.item_name) || costType;
    const qty = num(body?.qty);
    const unitPrice = roundMoney(num(body?.unit_price));
    let total = roundMoney(num(body?.total_amount ?? body?.amount));
    if (!total) total = roundMoney(qty * unitPrice);
    if (!(total > 0)) throw new Error('اكتب المبلغ أو الكمية والسعر');
    if (!Number.isFinite(total) || total > 100000000) throw new Error('المبلغ أكبر من الحد المسموح');
    const date = clean(body?.cost_date) || clean(body?.purchase_date) || clean(body?.expense_date) || today();
    const vals = [date, costType, itemName, qty, clean(body?.unit), unitPrice, total, clean(body?.supplier_name), clean(body?.note)];
    const label = `${costType}${itemName && itemName !== costType ? ' — ' + itemName : ''}`;
    if (id) {
      await tracked(req, `UPDATE workshop_costs SET cost_date=?,cost_type=?,item_name=?,qty=?,unit=?,unit_price=?,total_amount=?,supplier_name=?,note=? WHERE id=?`, [...vals, id]);
      await deleteWorkshopCashBySource('workshop_cost', id);
      await addWorkshopCashEntry({ kind: 'cost', amount: total, date, note: label, sourceType: 'workshop_cost', sourceRef: id, isAuto: 1, createdBy: actorName(req) });
      await rebuildWorkshopCashBalances();
      await recordAudit({ req, action: 'save-workshop-cost', entity_type: 'workshop_cost', entity_id: id, details: `تعديل مصروف ورشة: ${label} بـ ${total}` });
      return { success: true, id };
    }
    const ins = await tracked(req, `INSERT INTO workshop_costs (cost_date,cost_type,item_name,qty,unit,unit_price,total_amount,supplier_name,note,created_by) VALUES (?,?,?,?,?,?,?,?,?,?)`, [...vals, actorName(req)]);
    await addWorkshopCashEntry({ kind: 'cost', amount: total, date, note: label, sourceType: 'workshop_cost', sourceRef: ins.lastID, isAuto: 1, createdBy: actorName(req) });
    await rebuildWorkshopCashBalances();
    await recordAudit({ req, action: 'save-workshop-cost', entity_type: 'workshop_cost', entity_id: ins.lastID, details: `مصروف ورشة: ${label} بـ ${total}` });
    return { success: true, id: ins.lastID };
  }

  app.post('/save-workshop-cost', authRequired, canCosts, async (req, res) => {
    try { res.json(await saveCostRow(req, req.body)); }
    catch (e) { res.status(400).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-cost/:id', authRequired, canCostsDelete, async (req, res) => {
    try {
      const id = num(req.params.id);
      await tracked(req, `DELETE FROM workshop_costs WHERE id=?`, [id]);
      await deleteWorkshopCashBySource('workshop_cost', id);
      await recordAudit({ req, action: 'delete-workshop-cost', entity_type: 'workshop_cost', entity_id: id, details: 'حذف مصروف ورشة' });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // مسارات قديمة — بتكتب في نفس الجدول الموحّد علشان أي نداء قديم ما يقعش
  app.post('/save-workshop-material', authRequired, canCosts, async (req, res) => {
    try { res.json(await saveCostRow(req, { ...req.body, cost_type: clean(req.body?.category) || 'خامات' })); }
    catch (e) { res.status(400).json({ error: e.message }); }
  });
  app.post('/save-workshop-expense', authRequired, canCosts, async (req, res) => {
    try { res.json(await saveCostRow(req, { ...req.body, cost_type: clean(req.body?.category) || 'متنوع' })); }
    catch (e) { res.status(400).json({ error: e.message }); }
  });

  /* ---------- إنتاج الورشة ---------- */
  /* مرجع الأوردر هنا للقراءة والتوثيق بس. مفيش أي حركة بتتكتب في جدول
     الأوردرات ولا في حسابات المصنع — الورشة فاضلة معزولة زي ما اتفقنا. */
  app.get('/workshop-orders-lookup', authRequired, canView, async (req, res) => {
    try {
      const q = clean(req.query.q);
      const hasOrders = await getAsync(`SELECT name FROM sqlite_master WHERE type='table' AND name='orders'`);
      if (!hasOrders) return res.json({ orders: [] });
      const params = [];
      let where = '';
      if (q) {
        where = ` WHERE (CAST(o.id AS TEXT) LIKE ? OR COALESCE(o.store_ref,'') LIKE ? OR COALESCE(o.custName,'') LIKE ?)`;
        params.push(`%${q}%`, `%${q}%`, `%${q}%`);
      }
      const rows = await allAsync(
        `SELECT o.id, COALESCE(o.store_ref,'') store_ref, COALESCE(o.custName,'') custName,
                COALESCE(o.orderDate,'') orderDate, COALESCE(o.qty,0) qty,
                COALESCE(o.product_type,'') product_type, COALESCE(o.status,'') status
         FROM orders o${where} ORDER BY o.id DESC LIMIT 300`, params);
      await attachDisplayNoForRows(rows, 'id');
      res.json({ orders: rows });
    } catch (e) { res.json({ orders: [], error: e.message }); }
  });

  app.post('/save-workshop-production', authRequired, canCosts, async (req, res) => {
    try {
      const id = num(req.body?.id);
      const jobName = clean(req.body?.job_name);
      if (!jobName) return res.status(400).json({ error: 'اكتب اسم الشغلانة' });
      const qty = num(req.body?.qty);
      if (!(qty > 0)) return res.status(400).json({ error: 'اكتب عدد الشنط' });
      const unitPrice = roundMoney(num(req.body?.unit_price));
      let total = roundMoney(num(req.body?.total_amount));
      if (!total) total = roundMoney(qty * unitPrice);
      const costAmount = roundMoney(num(req.body?.cost_amount));
      const profit = req.body?.profit_amount === undefined || clean(req.body?.profit_amount) === ''
        ? roundMoney(total - costAmount)
        : roundMoney(num(req.body?.profit_amount));
      const orderId = num(req.body?.order_id);
      let orderRef = clean(req.body?.order_ref);
      let customer = clean(req.body?.customer_name);
      if (orderId) {
        const o = await getAsync(`SELECT id, COALESCE(store_ref,'') store_ref, COALESCE(custName,'') custName FROM orders WHERE id=?`, [orderId]).catch(() => null);
        if (o) { orderRef = orderRef || clean(o.store_ref) || String(o.id); customer = customer || clean(o.custName); }
      }
      const date = clean(req.body?.prod_date) || today();
      const status = clean(req.body?.status) || 'تحت التنفيذ';
      const collected = num(req.body?.collected) ? 1 : 0;
      const note = clean(req.body?.note);
      const vals = [date, jobName, orderId, orderRef, customer, qty, unitPrice, total, costAmount, profit, status, collected, note];

      const syncCash = async (rowId) => {
        await deleteWorkshopCashBySource('workshop_production', rowId);
        if (collected && total > 0) {
          await addWorkshopCashEntry({
            kind: 'production_in', amount: total, date,
            note: `تحصيل إنتاج: ${jobName}${orderRef ? ' — أوردر ' + orderRef : ''}`,
            sourceType: 'workshop_production', sourceRef: rowId, isAuto: 1, createdBy: actorName(req),
          });
        }
        await rebuildWorkshopCashBalances();
      };

      if (id) {
        await tracked(req, `UPDATE workshop_production SET prod_date=?,job_name=?,order_id=?,order_ref=?,customer_name=?,qty=?,unit_price=?,total_amount=?,cost_amount=?,profit_amount=?,status=?,collected=?,note=? WHERE id=?`, [...vals, id]);
        await syncCash(id);
        await recordAudit({ req, action: 'save-workshop-production', entity_type: 'workshop_production', entity_id: id, details: `تعديل شغلانة ورشة: ${jobName} (${qty} شنطة)` });
        return res.json({ success: true, id });
      }
      const ins = await tracked(req, `INSERT INTO workshop_production (prod_date,job_name,order_id,order_ref,customer_name,qty,unit_price,total_amount,cost_amount,profit_amount,status,collected,note,created_by) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, [...vals, actorName(req)]);
      await syncCash(ins.lastID);
      await recordAudit({ req, action: 'save-workshop-production', entity_type: 'workshop_production', entity_id: ins.lastID, details: `شغلانة ورشة: ${jobName} (${qty} شنطة) بمكسب ${profit}` });
      res.json({ success: true, id: ins.lastID });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-production/:id', authRequired, canCostsDelete, async (req, res) => {
    try {
      const id = num(req.params.id);
      await tracked(req, `DELETE FROM workshop_production WHERE id=?`, [id]);
      await deleteWorkshopCashBySource('workshop_production', id);
      await recordAudit({ req, action: 'delete-workshop-production', entity_type: 'workshop_production', entity_id: id, details: 'حذف شغلانة ورشة' });
      res.json({ success: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- رأس مال / خزنة الورشة ---------- */
  app.post('/save-workshop-cash-entry', authRequired, canCapital, async (req, res) => {
    try {
      const kind = clean(req.body?.entry_kind) || 'capital_in';
      if (!['capital_in', 'capital_out', 'income_in', 'adjust_in', 'adjust_out'].includes(kind))
        return res.status(400).json({ error: 'الحركات التلقائية بتتظبط من مكانها مش من هنا' });
      const amount = roundMoney(num(req.body?.amount));
      if (!(amount > 0) || amount > 100000000) return res.status(400).json({ error: 'اكتب مبلغ صحيح في الحد المسموح' });
      const id = await addWorkshopCashEntry({
        kind, amount, date: clean(req.body?.entry_date) || today(),
        note: clean(req.body?.note), sourceType: 'manual', isAuto: 0, createdBy: actorName(req), req,
      });
      await rebuildWorkshopCashBalances();
      await recordAudit({ req, action: 'save-workshop-cash-entry', entity_type: 'workshop_cash', entity_id: id, details: `${WORKSHOP_CASH_KINDS[kind].label}: ${amount}` });
      res.json({ success: true, id, balance: await workshopCashBalance() });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/delete-workshop-cash-entry/:id', authRequired, canCapital, async (req, res) => {
    try {
      const id = num(req.params.id);
      const row = await getAsync(`SELECT * FROM workshop_cash_ledger WHERE id=?`, [id]);
      if (!row) return res.status(404).json({ error: 'الحركة مش موجودة' });
      if (num(row.is_auto) === 1) return res.status(400).json({ error: 'الحركة دي تلقائية — امسحها من مكانها الأصلي (سلفة/قبض/مصروف/إنتاج).' });
      await tracked(req, `DELETE FROM workshop_cash_ledger WHERE id=?`, [id]);
      await rebuildWorkshopCashBalances();
      res.json({ success: true, balance: await workshopCashBalance() });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- كشف حساب صنايعي ---------- */
  app.get('/workshop-worker-statement/:id', authRequired, canWages, async (req, res) => {
    try {
      const id = num(req.params.id);
      const worker = await getAsync(`SELECT * FROM workshop_workers WHERE id=?`, [id]);
      if (!worker) return res.status(404).json({ error: 'الصنايعي مش موجود' });
      const from = clean(req.query.from), to = clean(req.query.to);
      const before = async (sql, params) => roundMoney(num((await getAsync(sql, params))?.v));

      // رصيد أول المدة = كل حركة قبل تاريخ البداية
      let opening = 0;
      if (from) {
        const oEarned = await before(`SELECT COALESCE(SUM(amount),0) v FROM workshop_attendance WHERE worker_id=? AND date(work_date) < date(?)`, [id, from]);
        const oDed = await before(`SELECT COALESCE(SUM(amount),0) v FROM workshop_deductions WHERE worker_id=? AND date(ded_date) < date(?)`, [id, from]);
        const oAdv = await before(`SELECT COALESCE(SUM(amount),0) v FROM workshop_advances WHERE worker_id=? AND date(advance_date) < date(?)`, [id, from]);
        const oPaid = await before(`SELECT COALESCE(SUM(net_amount),0) v FROM workshop_payouts WHERE worker_id=? AND date(payout_date) < date(?)`, [id, from]);
        opening = roundMoney(oEarned - oDed - oAdv - oPaid);
      }

      const pA = [id]; const wA = periodWhere('work_date', from, to, pA);
      const att = await allAsync(`SELECT id, work_date d, amount, pay_type, day_fraction, hours, hourly_rate, daily_wage, extra_amount, note, entry_kind, piece_qty, piece_rate FROM workshop_attendance WHERE worker_id=?${wA} ORDER BY date(work_date) ASC, id ASC`, pA);
      const pB = [id]; const wB = periodWhere('advance_date', from, to, pB);
      const adv = await allAsync(`SELECT id, advance_date d, amount, note FROM workshop_advances WHERE worker_id=?${wB}`, pB);
      const pC = [id]; const wC = periodWhere('payout_date', from, to, pC);
      const pay = await allAsync(`SELECT id, payout_date d, net_amount amount, note FROM workshop_payouts WHERE worker_id=?${wC}`, pC);
      const pD = [id]; const wD = periodWhere('ded_date', from, to, pD);
      const ded = await allAsync(`SELECT id, ded_date d, amount, hours, mode, reason FROM workshop_deductions WHERE worker_id=?${wD}`, pD);

      const kindOf = (r) => {
        const k = clean(r.entry_kind) || 'work';
        if (k === 'piece') return 'مقاولة';
        if (k === 'handle') return 'تركيب يد';
        return payTypeOf(r.pay_type) === 'hourly' ? 'شغل بالساعة' : 'شغل باليومية';
      };
      const detailOf = (r) => {
        const k = clean(r.entry_kind) || 'work';
        let text;
        if (k === 'piece') text = `${roundMoney(num(r.piece_qty))} شنطة × ${roundMoney(num(r.piece_rate))}`;
        else if (k === 'handle') text = `${roundMoney(num(r.piece_qty))} يد × ${roundMoney(num(r.piece_rate))} للألف`;
        else if (payTypeOf(r.pay_type) === 'hourly') text = `${roundMoney(num(r.hours))} ساعة × ${roundMoney(num(r.hourly_rate))}`;
        else text = `${num(r.day_fraction, 1)} يوم × ${roundMoney(num(r.daily_wage))}`;
        if (num(r.extra_amount)) text += ` + إضافي ${roundMoney(num(r.extra_amount))}`;
        if (r.note) text += ' — ' + r.note;
        return text;
      };

      const rows = [
        ...att.map(r => ({ sort: 1, date: r.d, kind: kindOf(r), detail: detailOf(r), credit: roundMoney(num(r.amount)), debit: 0, id: r.id })),
        ...ded.map(r => ({ sort: 2, date: r.d, kind: clean(r.mode) === 'hours' ? 'خصم ساعات' : 'خصم فلوس',
          detail: (clean(r.mode) === 'hours' ? `${roundMoney(num(r.hours))} ساعة — ` : '') + (r.reason || ''),
          credit: 0, debit: roundMoney(num(r.amount)), id: r.id })),
        ...adv.map(r => ({ sort: 3, date: r.d, kind: 'سلفة', detail: r.note || '', credit: 0, debit: roundMoney(num(r.amount)), id: r.id })),
        ...pay.map(r => ({ sort: 4, date: r.d, kind: 'قبض', detail: r.note || '', credit: 0, debit: roundMoney(num(r.amount)), id: r.id })),
      ].sort((a, b) => String(a.date).localeCompare(String(b.date)) || num(a.sort) - num(b.sort) || num(a.id) - num(b.id));

      let running = opening;
      for (const r of rows) { running = roundMoney(running + num(r.credit) - num(r.debit)); r.balance = running; }

      const isWork = (r) => (clean(r.entry_kind) || 'work') === 'work';
      const pick = (list, pred, field) => roundMoney(list.filter(pred).reduce((a, r) => a + num(r[field]), 0));
      const hours = pick(att, r => isWork(r) && payTypeOf(r.pay_type) === 'hourly', 'hours');
      const days = pick(att, r => isWork(r) && payTypeOf(r.pay_type) !== 'hourly', 'day_fraction');
      const hourlyEarn = pick(att, isWork, 'amount');
      const pieceEarn = pick(att, r => clean(r.entry_kind) === 'piece', 'amount');
      const handleEarn = pick(att, r => clean(r.entry_kind) === 'handle', 'amount');
      const pieces = pick(att, r => clean(r.entry_kind) === 'piece', 'piece_qty');
      const handles = pick(att, r => clean(r.entry_kind) === 'handle', 'piece_qty');
      const earned = roundMoney(hourlyEarn + pieceEarn + handleEarn);
      const deductionMoney = roundMoney(ded.reduce((a, r) => a + num(r.amount), 0));
      const deductionHours = roundMoney(ded.reduce((a, r) => a + (clean(r.mode) === 'hours' ? num(r.hours) : 0), 0));
      const advances = roundMoney(adv.reduce((a, r) => a + num(r.amount), 0));
      const paid = roundMoney(pay.reduce((a, r) => a + num(r.amount), 0));

      const approval = (from && to)
        ? await getAsync(`SELECT status, approved_by, approved_at, note FROM workshop_week_approvals WHERE worker_id=? AND week_from=? AND week_to=?`, [id, from, to])
        : null;

      res.json({
        worker: {
          id: worker.id, name: worker.name, job_title: worker.job_title,
          worker_kind: clean(worker.worker_kind) || 'craftsman',
          pay_type: payTypeOf(worker.pay_type), pay_type_label: PAY_TYPES[payTypeOf(worker.pay_type)],
          daily_wage: roundMoney(num(worker.daily_wage)), hourly_rate: roundMoney(num(worker.hourly_rate)),
          handle_rate: roundMoney(num(worker.handle_rate)), phone: worker.phone,
        },
        period_from: from, period_to: to, opening_balance: opening, rows, closing_balance: roundMoney(running),
        approval: stripMeta(approval) || null,
        totals: {
          earned, hourly_earn: hourlyEarn, piece_earn: pieceEarn, handle_earn: handleEarn,
          hours, days, pieces, handles,
          deductions: deductionMoney, deduction_hours: deductionHours,
          advances, paid,
          net_due: roundMoney(earned - deductionMoney - advances - paid),
        },
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ---------- تقرير ربح وخسارة الورشة ---------- */
  app.get('/workshop-profit-report', authRequired, canView, async (req, res) => {
    try {
      if (!(hasPerm(req.user, 'perm_view_workshop_totals') || hasPerm(req.user, 'perm_manage_workshop')))
        return res.status(403).json({ error: 'مالكش صلاحية على إجماليات الورشة' });
      const from = clean(req.query.from), to = clean(req.query.to);
      const pA = []; const wA = periodWhere('work_date', from, to, pA).replace(/^ AND/, ' WHERE');
      const labour = num((await getAsync(`SELECT COALESCE(SUM(amount),0) v FROM workshop_attendance${wA}`, pA))?.v);
      const pB = []; const wB = periodWhere('cost_date', from, to, pB).replace(/^ AND/, ' WHERE');
      const costs = num((await getAsync(`SELECT COALESCE(SUM(total_amount),0) v FROM workshop_costs${wB}`, pB))?.v);
      const pC = []; const wC = periodWhere('prod_date', from, to, pC).replace(/^ AND/, ' WHERE');
      const prodRow = await getAsync(`SELECT COALESCE(SUM(total_amount),0) revenue, COALESCE(SUM(profit_amount),0) declared, COALESCE(SUM(qty),0) qty, COUNT(*) jobs FROM workshop_production${wC}`, pC);
      const byType = await allAsync(`SELECT cost_type t, COALESCE(SUM(total_amount),0) v, COUNT(*) c FROM workshop_costs${wB} GROUP BY cost_type ORDER BY v DESC`, pB);
      const revenue = roundMoney(num(prodRow?.revenue));
      const operating = roundMoney(labour + costs);
      res.json({
        period_from: from, period_to: to,
        revenue, jobs: num(prodRow?.jobs), bags: roundMoney(num(prodRow?.qty)),
        labour_cost: roundMoney(labour), costs_total: roundMoney(costs),
        operating_cost: operating,
        net_profit: roundMoney(revenue - operating),
        declared_profit: roundMoney(num(prodRow?.declared)),
        margin_pct: revenue > 0 ? roundMoney(((revenue - operating) / revenue) * 100) : 0,
        cost_breakdown: byType.map(r => ({ type: clean(r.t) || 'متنوع', total: roundMoney(num(r.v)), count: num(r.c) })),
        cash_balance: await workshopCashBalance(),
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  /* ===================== 6) فحوصات الورشة للـ health check ===================== */
  async function workshopHealthChecks() {
    const issues = [];
    const push = (severity, title, details, data = {}) => issues.push({ severity, title, details, data: { module: 'workshop', ...data } });

    const orphanAtt = await allAsync(`SELECT a.id, a.worker_id FROM workshop_attendance a LEFT JOIN workshop_workers w ON w.id=a.worker_id WHERE w.id IS NULL LIMIT 200`);
    if (orphanAtt.length) push('error', 'يوميات ورشة مرتبطة بصنايعي محذوف', `${orphanAtt.length} سطر يومية بدون صنايعي.`, { repair_mode: 'auto', repair_key: 'workshop_orphan_attendance', affected_count: orphanAtt.length });

    const orphanAdv = await allAsync(`SELECT a.id FROM workshop_advances a LEFT JOIN workshop_workers w ON w.id=a.worker_id WHERE w.id IS NULL LIMIT 200`);
    if (orphanAdv.length) push('error', 'سلف ورشة مرتبطة بصنايعي محذوف', `${orphanAdv.length} سلفة بدون صنايعي.`, { repair_mode: 'auto', repair_key: 'workshop_orphan_advances', affected_count: orphanAdv.length });

    const orphanPay = await allAsync(`SELECT p.id FROM workshop_payouts p LEFT JOIN workshop_workers w ON w.id=p.worker_id WHERE w.id IS NULL LIMIT 200`);
    if (orphanPay.length) push('error', 'قبض ورشة مرتبط بصنايعي محذوف', `${orphanPay.length} عملية قبض بدون صنايعي.`, { repair_mode: 'auto', repair_key: 'workshop_orphan_payouts', affected_count: orphanPay.length });

    // حركات كاش تلقائية بدون مصدر
    const orphanCash = await allAsync(
      `SELECT c.id, c.source_type, c.source_ref FROM workshop_cash_ledger c WHERE c.is_auto=1 AND (
         (c.source_type='workshop_advance'    AND NOT EXISTS (SELECT 1 FROM workshop_advances   x WHERE x.id=CAST(c.source_ref AS INTEGER))) OR
         (c.source_type='workshop_payout'     AND NOT EXISTS (SELECT 1 FROM workshop_payouts    x WHERE x.id=CAST(c.source_ref AS INTEGER))) OR
         (c.source_type='workshop_cost'       AND NOT EXISTS (SELECT 1 FROM workshop_costs      x WHERE x.id=CAST(c.source_ref AS INTEGER))) OR
         (c.source_type='workshop_production' AND NOT EXISTS (SELECT 1 FROM workshop_production x WHERE x.id=CAST(c.source_ref AS INTEGER)))
       ) LIMIT 200`);
    if (orphanCash.length) push('error', 'حركات خزنة ورشة بدون مصدر', `${orphanCash.length} حركة تلقائية مصدرها اتمسح.`, { repair_mode: 'auto', repair_key: 'workshop_orphan_cash', affected_count: orphanCash.length });

    // حركة ناقصة في الخزنة لكل سلفة/قبض/مصروف
    for (const [table, srcType, amountField, label] of [
      ['workshop_advances', 'workshop_advance', 'amount', 'سلفة'],
      ['workshop_payouts', 'workshop_payout', 'net_amount', 'قبض'],
      ['workshop_costs', 'workshop_cost', 'total_amount', 'مصروف ورشة'],
    ]) {
      const missing = await allAsync(
        `SELECT x.id, x.${amountField} amount FROM ${table} x
         WHERE NOT EXISTS (SELECT 1 FROM workshop_cash_ledger c WHERE c.source_type=? AND c.source_ref=CAST(x.id AS TEXT))
         LIMIT 200`, [srcType]);
      if (missing.length) push('warn', `${label} مش متسجل في خزنة الورشة`, `${missing.length} حركة ${label} مش موجودة في الخزنة.`, { repair_mode: 'auto', repair_key: 'workshop_missing_cash', affected_count: missing.length });
    }

    // شغلانة متعلّم عليها «اتحصلت» ومفيش حركة تحصيل في الخزنة
    const missingProd = await allAsync(
      `SELECT p.id FROM workshop_production p WHERE p.collected=1 AND p.total_amount>0
       AND NOT EXISTS (SELECT 1 FROM workshop_cash_ledger c WHERE c.source_type='workshop_production' AND c.source_ref=CAST(p.id AS TEXT)) LIMIT 200`);
    if (missingProd.length) push('warn', 'تحصيل إنتاج مش متسجل في خزنة الورشة', `${missingProd.length} شغلانة متعلّم عليها إنها اتحصلت ومفيش حركة في الخزنة.`, { repair_mode: 'auto', repair_key: 'workshop_missing_cash', affected_count: missingProd.length });

    // شغلانة اتحصلت في الخزنة وهي مش متعلّم عليها
    const staleProd = await allAsync(
      `SELECT c.id FROM workshop_cash_ledger c WHERE c.source_type='workshop_production'
       AND EXISTS (SELECT 1 FROM workshop_production p WHERE p.id=CAST(c.source_ref AS INTEGER) AND p.collected=0) LIMIT 200`);
    if (staleProd.length) push('warn', 'تحصيل إنتاج في الخزنة لشغلانة مش متحصلة', `${staleProd.length} حركة تحصيل المفروض تتشال.`, { repair_mode: 'auto', repair_key: 'workshop_stale_production_cash', affected_count: staleProd.length });

    // الأرصدة الجارية غلط
    const ledger = await allAsync(`SELECT id, delta, balance_after FROM workshop_cash_ledger ORDER BY date(entry_date) ASC, id ASC`);
    let running = 0, drift = 0;
    for (const row of ledger) { running = roundMoney(running + num(row.delta)); if (Math.abs(running - num(row.balance_after)) > 0.01) drift++; }
    if (drift) push('warn', 'أرصدة خزنة الورشة محتاجة إعادة بناء', `${drift} سطر رصيده الجاري مش مظبوط.`, { repair_mode: 'auto', repair_key: 'workshop_rebuild_cash', affected_count: drift });

    // صنايعي مقبوض أكتر من المستحق
    const workers = await allAsync(`SELECT id, name FROM workshop_workers`);
    for (const w of workers) {
      const t = await workerTotals(w.id, {});
      if (t.balance < -0.5) push('warn', 'صنايعي أخد أكتر من مستحقاته', `${w.name}: أخد بزيادة ${Math.abs(t.balance).toLocaleString('en-US')} جنيه (مستحق ${t.earned} — سلف ${t.advances} — قبض ${t.paid}).`, { repair_mode: 'manual', action_hint: 'راجع اليوميات أو سجّل يومية ناقصة للصنايعي ده.', worker_id: w.id });
    }

    // تركيب اليد بيتحاسب بالألف، مش بالساعة أو باليومية.
    const badRate = await allAsync(`SELECT id, name, worker_kind FROM workshop_workers
      WHERE is_active=1 AND CASE
        WHEN worker_kind='handle_mounter' THEN COALESCE(handle_rate,0)<=0
        WHEN pay_type='hourly' THEN COALESCE(hourly_rate,0)<=0
        ELSE COALESCE(daily_wage,0)<=0
      END LIMIT 100`);
    if (badRate.length) {
      const names = (mounts) => badRate.filter(w => (w.worker_kind === 'handle_mounter') === mounts).map(w => w.name).join('، ');
      const hourlyOrDaily = names(false), handleMounters = names(true);
      const details = [hourlyOrDaily && `${hourlyOrDaily}: محتاجين يومية أو سعر ساعة.`, handleMounters && `${handleMounters}: محتاجين سعر الألف يد.`].filter(Boolean).join(' ');
      push('warn', 'صنايعية من غير سعر محدد', details, { repair_mode: 'manual', action_hint: 'عدّل ملف الصنايعي وحط السعر المناسب لطريقة حسابه.' });
    }

    // يومية بمبلغ صفر
    const zeroAtt = await allAsync(`SELECT id, worker_name, work_date FROM workshop_attendance WHERE amount<=0 LIMIT 100`);
    if (zeroAtt.length) push('warn', 'يوميات ورشة بمبلغ صفر', `${zeroAtt.length} يومية متسجلة بصفر — غالبًا السعر مش متحط على الصنايعي.`, { repair_mode: 'auto', repair_key: 'workshop_zero_attendance', affected_count: zeroAtt.length });

    return issues;
  }

  async function workshopRepair(repairKey) {
    const done = [];
    if (!repairKey || repairKey === 'workshop_orphan_attendance') {
      const r = await runAsync(`DELETE FROM workshop_attendance WHERE worker_id NOT IN (SELECT id FROM workshop_workers)`);
      if (r.changes) done.push(`مسح ${r.changes} يومية بدون صنايعي`);
    }
    if (!repairKey || repairKey === 'workshop_orphan_advances') {
      const r = await runAsync(`DELETE FROM workshop_advances WHERE worker_id NOT IN (SELECT id FROM workshop_workers)`);
      if (r.changes) done.push(`مسح ${r.changes} سلفة بدون صنايعي`);
    }
    if (!repairKey || repairKey === 'workshop_orphan_payouts') {
      const r = await runAsync(`DELETE FROM workshop_payouts WHERE worker_id NOT IN (SELECT id FROM workshop_workers)`);
      if (r.changes) done.push(`مسح ${r.changes} قبض بدون صنايعي`);
    }
    if (!repairKey || repairKey === 'workshop_orphan_cash') {
      const r = await runAsync(
        `DELETE FROM workshop_cash_ledger WHERE is_auto=1 AND (
           (source_type='workshop_advance'    AND CAST(source_ref AS INTEGER) NOT IN (SELECT id FROM workshop_advances)) OR
           (source_type='workshop_payout'     AND CAST(source_ref AS INTEGER) NOT IN (SELECT id FROM workshop_payouts)) OR
           (source_type='workshop_cost'       AND CAST(source_ref AS INTEGER) NOT IN (SELECT id FROM workshop_costs)) OR
           (source_type='workshop_production' AND CAST(source_ref AS INTEGER) NOT IN (SELECT id FROM workshop_production)))`);
      if (r.changes) done.push(`مسح ${r.changes} حركة خزنة ورشة بدون مصدر`);
    }
    if (!repairKey || repairKey === 'workshop_stale_production_cash') {
      const r = await runAsync(
        `DELETE FROM workshop_cash_ledger WHERE source_type='workshop_production'
         AND CAST(source_ref AS INTEGER) IN (SELECT id FROM workshop_production WHERE collected=0)`);
      if (r.changes) done.push(`مسح ${r.changes} حركة تحصيل إنتاج ملغية`);
    }
    if (!repairKey || repairKey === 'workshop_missing_cash') {
      let added = 0;
      for (const [table, srcType, amountField, dateField, kind, label] of [
        ['workshop_advances', 'workshop_advance', 'amount', 'advance_date', 'advance', 'سلفة'],
        ['workshop_payouts', 'workshop_payout', 'net_amount', 'payout_date', 'payout', 'قبض'],
        ['workshop_costs', 'workshop_cost', 'total_amount', 'cost_date', 'cost', 'مصروف ورشة'],
      ]) {
        const missing = await allAsync(
          `SELECT x.id, x.${amountField} amount, x.${dateField} d FROM ${table} x
           WHERE NOT EXISTS (SELECT 1 FROM workshop_cash_ledger c WHERE c.source_type=? AND c.source_ref=CAST(x.id AS TEXT))`, [srcType]);
        for (const row of missing) {
          if (!(num(row.amount) > 0)) continue;
          await addWorkshopCashEntry({ kind, amount: row.amount, date: row.d, note: `${label} (إصلاح تلقائي)`, sourceType: srcType, sourceRef: row.id, isAuto: 1, createdBy: 'system' });
          added++;
        }
      }
      const missingProd = await allAsync(
        `SELECT p.id, p.total_amount amount, p.prod_date d, p.job_name FROM workshop_production p
         WHERE p.collected=1 AND p.total_amount>0
         AND NOT EXISTS (SELECT 1 FROM workshop_cash_ledger c WHERE c.source_type='workshop_production' AND c.source_ref=CAST(p.id AS TEXT))`);
      for (const row of missingProd) {
        await addWorkshopCashEntry({ kind: 'production_in', amount: row.amount, date: row.d, note: `تحصيل إنتاج: ${row.job_name} (إصلاح تلقائي)`, sourceType: 'workshop_production', sourceRef: row.id, isAuto: 1, createdBy: 'system' });
        added++;
      }
      if (added) done.push(`تسجيل ${added} حركة ناقصة في خزنة الورشة`);
    }
    if (!repairKey || repairKey === 'workshop_zero_attendance') {
      const rows = await allAsync(`SELECT a.id, a.pay_type, a.day_fraction, a.hours, a.extra_amount, a.deduction_amount, w.daily_wage, w.hourly_rate FROM workshop_attendance a JOIN workshop_workers w ON w.id=a.worker_id WHERE a.amount<=0`);
      let fixed = 0;
      for (const row of rows) {
        const payType = payTypeOf(row.pay_type);
        const amount = computeAttendanceAmount({
          payType,
          fraction: num(row.day_fraction, 1), wage: num(row.daily_wage),
          hours: num(row.hours), rate: num(row.hourly_rate),
          extra: num(row.extra_amount), deduction: num(row.deduction_amount),
        });
        if (amount > 0) {
          await runAsync(`UPDATE workshop_attendance SET daily_wage=?, hourly_rate=?, amount=? WHERE id=?`,
            [roundMoney(num(row.daily_wage)), roundMoney(num(row.hourly_rate)), amount, row.id]);
          fixed++;
        }
      }
      if (fixed) done.push(`تصحيح ${fixed} يومية كانت بصفر`);
    }
    // دايمًا نعيد بناء الأرصدة في الآخر
    await rebuildWorkshopCashBalances();
    if (repairKey === 'workshop_rebuild_cash') done.push('إعادة بناء أرصدة خزنة الورشة');
    return done;
  }

  return { ensureWorkshopSchema, workshopHealthChecks, workshopRepair, workshopCashBalance, rebuildWorkshopCashBalances };
}

module.exports = { register, WORKSHOP_CASH_KINDS, WORKSHOP_DEFAULT_COST_TYPES, PAY_TYPES };
