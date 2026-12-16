'use strict';

// ---------------------------------------------------------------------------
// فحص ترحيل الورشة على مسار Fast Start (v10.20)
//
// قاعدة محمد الحية مش بتعمل الترحيل الكامل كل مرة: لو علامة نسخة السكيمة
// موجودة، ensureSchema بيرجع بدري (mode: 'fast'). موديولات جديدة بتتحط سكيمتها
// في المسار ده كمان، وإلا القاعدة الحية هتفضل على سكيمة قديمة (ده اللي حصل مع
// جداول بوابة التاجر). الاختبار ده بيمنع رجوع الغلطة تاني للورشة.
// ---------------------------------------------------------------------------

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const serverSource = fs.readFileSync(path.join(root, 'server.js'), 'utf8');
const workshopSource = fs.readFileSync(path.join(root, 'module_workshop.js'), 'utf8');

function fastStartBlock() {
  const start = serverSource.indexOf('async function ensureSchema(');
  assert.ok(start > 0, 'ensureSchema مش موجودة في server.js');
  const end = serverSource.indexOf("return { mode: 'fast'", start);
  assert.ok(end > start, 'مسار Fast Start مش موجود');
  return serverSource.slice(start, end);
}

test('مسار Fast Start بيعمل سكيمة الورشة قبل ما يرجع', () => {
  const block = fastStartBlock();
  assert.ok(
    block.includes('ensureWorkshopSchema'),
    'مسار Fast Start لازم ينادي CZ_MODULES.workshop.ensureWorkshopSchema() — من غيره القاعدة الحية مش هتاخد أعمدة وجداول v10.20'
  );
});

test('قائمة الصنايعية الحقيقية موجودة في الموديول', () => {
  const craftsmen = ['ياسر', 'عبده', 'عبده العفيري', 'صبحي', 'نونو', 'محمد سعد', 'بودي'];
  const mounters = ['أم عبير', 'أم ياسين', 'أم إسلام'];
  for (const name of [...craftsmen, ...mounters]) {
    assert.ok(workshopSource.includes(`'${name}'`), `الاسم ${name} مش موجود في قائمة التحميل`);
  }
});

test('تحميل القائمة بيتعمل مرة واحدة بس', () => {
  assert.ok(workshopSource.includes("runOnce('real_roster_v1'"), 'قائمة الصنايعية لازم تكون محمية بـ runOnce عشان ما تتكررش كل تشغيل');
  assert.ok(workshopSource.includes("runOnce('deductions_to_own_table_v1'"), 'ترحيل الخصومات القديمة لازم يكون محمي بـ runOnce');
  assert.ok(workshopSource.includes('CREATE TABLE IF NOT EXISTS workshop_migrations'), 'جدول تتبع الترحيل مش موجود');
});

test('أعمدة v10.20 بتتضاف بأمان للقاعدة القديمة', () => {
  for (const col of ['worker_kind', 'handle_rate', 'piece_rate', 'entry_kind', 'piece_qty', 'piece_rate']) {
    assert.ok(workshopSource.includes(`'${col}'`), `العمود ${col} مش بيتضاف`);
  }
  assert.ok(workshopSource.includes('CREATE TABLE IF NOT EXISTS workshop_deductions'), 'جدول الخصومات مش موجود');
  assert.ok(workshopSource.includes('CREATE TABLE IF NOT EXISTS workshop_week_approvals'), 'جدول اعتماد الأسبوع مش موجود');
  assert.ok(workshopSource.includes('DROP INDEX IF EXISTS idx_workshop_attendance_day'), 'الفهرس الفريد القديم لازم يتشال عشان يبقى فيه أكتر من سطر في اليوم');
});
