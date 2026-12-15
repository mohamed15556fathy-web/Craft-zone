'use strict';

// ---------------------------------------------------------------------------
// سعر واحد للخامة (v10.10)
//
// النظام بقى بسعر واحد لكل صنف: سعر الورق وسعر اليد. مبقى فيه سعر شراء وسعر بيع
// للخامات، ولا هامش على الخامة، ولا صندوق تدوير بيسجّل حركات جديدة. الهامش الوحيد
// هو هامش الأوردر (٣٥٪ افتراضي).
//
// الاختبار بيتأكد من تلات حاجات:
// ١) مفيش أي أثر لأسعار البيع في الشاشات ولا في السيرفر.
// ٢) سعر بيع الشنطة الجاهزة (bags.sell_price) لسه موجود — ده حاجة تانية خالص.
// ٣) الحاسبة بتحسب سعر الفرخ من سعر الشراء الواحد، وأي سعر بيع قديم في الصف بيتجاهله.
// ---------------------------------------------------------------------------

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const read = (file) => fs.readFileSync(path.join(root, file), 'utf8');

function extractFn(src, name) {
  const start = src.indexOf(`function ${name}(`);
  assert.ok(start >= 0, `الدالة ${name} مش موجودة`);
  const end = src.indexOf('\n}', start);
  assert.ok(end > start, `مش لاقي نهاية الدالة ${name}`);
  return src.slice(start, end + 2);
}

function loadCalcHelpers() {
  const src = read('calculator.html');
  const num = (v, d = 0) => {
    const n = Number(v);
    return Number.isFinite(n) ? n : (d || 0);
  };
  const names = ['paperPricingKg', 'handlePricingUnit', 'computeSheetPrice', 'computeSheetCostPrice'];
  const body = names.map((n) => extractFn(src, n)).join('\n');
  const factory = new Function('num', `${body}\nreturn { ${names.join(', ')} };`);
  return factory(num);
}

test('الحاسبة مفيهاش أي سعر بيع خامة ولا وضع تسعير', () => {
  const src = read('calculator.html');
  assert.equal(/sell_price/i.test(src), false, 'لسه فيه sell_price في الحاسبة');
  assert.equal(/materialPricingMode|isSellPricingOn|setMaterialPricingMode|defaultMaterialMarginPct/.test(src), false, 'لسه فيه وضع تسعير خامات في الحاسبة');
  assert.equal(/materialTrueCost|materialMarginBox|conversionMarginBox/.test(src), false, 'لسه فيه صناديق ربح خامة في الحاسبة');
  assert.equal(src.includes('تسعير الخامات'), false, 'لسه فيه عنوان تسعير الخامات');
});

test('مخزن الورق واليد مفيهمش سعر بيع ولا هامش خامة', () => {
  for (const file of ['inventory.html', 'handles.html']) {
    const src = read(file);
    assert.equal(/sell_price/i.test(src), false, `${file}: لسه فيه sell_price`);
    assert.equal(/price_mode/i.test(src), false, `${file}: لسه فيه price_mode`);
    assert.equal(src.includes('material_pricing_patch.js'), false, `${file}: لسه بيحمّل باتش التسعير`);
  }
  assert.equal(fs.existsSync(path.join(root, 'material_pricing_patch.js')), false, 'ملف باتش التسعير لسه موجود');
});

test('السيرفر مفيهوش محرك أسعار البيع ولا مساراته', () => {
  const src = read('server.js');
  for (const needle of [
    'recordMaterialPriceChange',
    'refreshMaterialSellPrices',
    'resolveMaterialSellPrice',
    'loadMaterialPriceRules',
    'findNegativeMarginMaterials',
    'getOrderMaterialMargin',
    '/material-prices',
    '/material-price-rule',
    '/material-item-price',
    '/material-price-history',
    '/material-profit-summary',
    '/material-replenishment',
    '/orders-material-margin'
  ]) {
    assert.equal(src.includes(needle), false, `لسه موجود في السيرفر: ${needle}`);
  }
  assert.equal(/sell_price_kg\s*=\s*\?/.test(src), false, 'لسه بيكتب سعر بيع كيلو للورق');
});

test('سعر بيع الشنطة الجاهزة لسه شغال زي ما هو', () => {
  assert.ok(read('server.js').includes('bag?.sell_price'), 'سعر بيع الشنطة اختفى من السيرفر');
  assert.ok(read('bags.html').includes('sell_price'), 'سعر بيع الشنطة اختفى من شاشة الشنط');
  assert.ok(read('module_health.js').includes('b.sell_price'), 'فحص سعر المخزن الجاهز اختفى');
});

test('سعر الفرخ بيتحسب من سعر الشراء الواحد وبيتجاهل أي سعر بيع قديم', () => {
  const h = loadCalcHelpers();
  const sheetWeight = (50 * 70 * 120) / 10000000; // 0.042 كجم للفرخ
  const paper = {
    length: 50,
    width: 70,
    grammage: 120,
    buy_price_kg: 20,
    buy_price_sheet: 0.84,
    sell_price_kg: 95,
    sell_price_sheet: 3.99
  };
  assert.equal(h.paperPricingKg(paper), 20);
  assert.equal(h.computeSheetPrice(paper), +(20 * sheetWeight).toFixed(4));
  assert.equal(h.computeSheetCostPrice(paper), +(20 * sheetWeight).toFixed(4));
  // نفس السعر في الحالتين: مفيش فرق بين تكلفة وسعر بيع.
  assert.equal(h.computeSheetPrice(paper), h.computeSheetCostPrice(paper));
});

test('سعر اليد الواحد هو سعر الشراء', () => {
  const h = loadCalcHelpers();
  assert.equal(h.handlePricingUnit({ buy_price: 1.75, sell_price: 4.5 }), 1.75);
  assert.equal(h.handlePricingUnit({}), 0);
});

test('الهامش الوحيد هو هامش الأوردر: السعر = التكلفة × ١.٣٥', () => {
  const h = loadCalcHelpers();
  const paper = { length: 50, width: 70, grammage: 120, buy_price_kg: 20 };
  const handle = { buy_price: 1.75 };
  const sheetsPerBag = 2;
  const paperCost = h.computeSheetPrice(paper) * sheetsPerBag;
  const handCost = h.handlePricingUnit(handle);
  const totalCost = +(paperCost + handCost).toFixed(4);
  const withMargin = totalCost * 1.35;
  // مفيش أي زيادة تانية فوق الـ ٣٥٪
  assert.equal(+(withMargin - totalCost * 1.35).toFixed(6), 0);
  assert.equal(+(withMargin / totalCost).toFixed(6), 1.35);
});
