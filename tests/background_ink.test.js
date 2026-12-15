'use strict';
// حماية لطريقتين اتفق عليهم المستخدم (١٥ ديسمبر ٢٠٢٦):
// ١) لون الورق بيتبع نوعه: كرافت بس هو اللي بيختار بني/أبيض، والباقي أبيض وخانته مخفية.
// ٢) «أرضية» زرار عادي في الحاسبة: تكلفة الطباعة × ٢، الزنكات زي ما هي.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const root = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(root, f), 'utf8');

test('السيرفر بيضاعف تكلفة الطباعة لما «أرضية» تكون مفتوحة', () => {
  const src = read('server.js');
  assert.ok(src.includes("const inkFactor = num(order?.background_ink) === 1 ? 2 : 1;"), 'معامل الحبر مش موجود');
  assert.ok(src.includes('tier.printCost * colorsCount * printUnits * inkFactor'), 'طباعة الأوفست مش مضروبة في المعامل');
  const silk = src.split('qty * silkUnit * inkFactor').length - 1;
  assert.equal(silk, 2, 'طباعة السلك سكرين لازم تتضاعف في الحالتين (جاهز ومخصوص)');
});

test('الزنكات ما بتتأثرش بـ«أرضية»', () => {
  const src = read('server.js');
  assert.ok(src.includes('out.cost_zinc = tier.zincCost * colorsCount;'), 'الزنكات اتغيرت');
  assert.ok(!src.includes('zincCost * colorsCount * inkFactor'), 'الزنكات مايصحّ تتضاعف');
});

test('الحاسبة بتحسب «أرضية» × ٢ وتخفي لون الورق لغير الكرافت', () => {
  const src = read('calculator.html');
  const twice = src.split('(d.backgroundInk ? 2 : 1)').length - 1;
  assert.equal(twice, 2, 'الحاسبة لازم تضاعف الطباعة (سلك سكرين + أوفست)');
  assert.ok(src.includes('backgroundInk: !!document.getElementById(\'background_ink\')?.checked'), 'قيمة أرضية مش بتوصل للحساب');
  assert.ok(src.includes("cf.classList.toggle('hidden', isWhiteFixedPaperType(type))"), 'خانة اللون مش بتتخفي لغير الكرافت');
});

test('فورم الأوردر بيبعت «أرضية» وبيخفي اللون لغير الكرافت', () => {
  const src = read('add_order.html');
  assert.ok(src.includes("background_ink: (el(index, 'background_ink')?.checked) ? '1' : '0'"), 'الفورم مش بيبعت أرضية');
  assert.ok(src.includes("if(cw) cw.style.display='none';"), 'الفورم مش بيخفي خانة اللون');
  assert.ok(src.includes("bgWrap.style.display = printType === 'سادة' ? 'none' : 'flex';"), 'زرار أرضية لازم يظهر بس لما فيه طباعة');
});

test('عمود background_ink موجود في جدول الأوردرات', () => {
  const src = read('server.js');
  assert.ok(src.includes("['background_ink','INTEGER DEFAULT 0']"), 'العمود مش مضاف للترحيل');
  assert.ok(src.includes('store_push_enabled,background_ink) VALUES'), 'الإدخال مش بيحفظ أرضية');
  assert.ok(src.includes('notes=?,order_page_name=?,background_ink=? WHERE id=?'), 'تعديل الأوردر مش بيحفظ أرضية');
});
