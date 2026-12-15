'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const pricing = require('../lib/order_pricing');

// ---------------------------------------------------------------------------
// النسخة اللي في المتصفح، منسوخة حرفيًا من:
//   add_order.html  suggestReadyStockSaleTotal()
//   calculator.html renderSummary()
// الاختبارات تحت بتقارن مخرجات السيرفر بمخرجات النسخة دي على مقاسات وأسعار
// حقيقية، وبتفشل لو أي من الاتنين اتغير لوحده.
// ---------------------------------------------------------------------------
function browserReadyStockTotal({ sellPrice, qty, printType, silkExtraPerUnit }) {
  const qtyValue = Number(qty) || 0;
  let suggestedTotal = (Number(sellPrice) || 0) * qtyValue;
  if (String(printType || '') === 'سلك سكرين') suggestedTotal += qtyValue * (Number(silkExtraPerUnit) || 0);
  return Number(suggestedTotal.toFixed(2));
}

function browserCustomTotal({ paperCost, extras, qty, margin }) {
  const num = (v) => (Number.isFinite(Number(v)) ? Number(v) : 0);
  const total = Number((num(paperCost) + extras.reduce((s, v) => s + num(v), 0)).toFixed(2));
  const unit = qty > 0 ? Number((total / qty).toFixed(4)) : 0;
  const sell = Number((unit * (1 + (Number(margin) / 100))).toFixed(4));
  return Number((sell * qty).toFixed(2));
}

const SPECS = [
  // [paperCost, extras, qty, margin]
  [3295.0, [50, 0, 0, 0], 500, 35],
  [1000, [50, 200, 150, 100], 300, 35],
  [845.25, [50, 0, 0, 100], 250, 30],
  [12500, [50, 900, 250, 100, 60], 1000, 25],
  [620.4, [50, 120, 60, 100], 180, 40],
  [2980.75, [50, 0, 0, 0], 400, 35],
  [437.6, [50, 60, 0, 100], 90, 45],
  [15000, [50, 1500, 500, 100, 120], 2000, 20],
  [77.5, [50, 0, 0, 0], 25, 60],
  [2450, [50, 300, 150, 100, 80], 350, 32.5],
  [90.1, [50, 0, 0, 100], 60, 35],
  [6100, [50, 450, 250, 100, 40], 700, 28],
];

test('سعر المخزن الجاهز مطابق للصفحة على 12 حالة', () => {
  const cases = [
    { sellPrice: 6.59, qty: 500, printType: 'سادة', silkExtraPerUnit: 5 },
    { sellPrice: 6.59, qty: 500, printType: 'سلك سكرين', silkExtraPerUnit: 5 },
    { sellPrice: 12.5, qty: 120, printType: 'سادة', silkExtraPerUnit: 5 },
    { sellPrice: 3.25, qty: 1000, printType: 'سلك سكرين', silkExtraPerUnit: 7 },
    { sellPrice: 0, qty: 50, printType: 'سادة', silkExtraPerUnit: 5 },
    { sellPrice: 8, qty: 0, printType: 'سادة', silkExtraPerUnit: 5 },
    { sellPrice: 14.75, qty: 33, printType: 'أوفست', silkExtraPerUnit: 5 },
    { sellPrice: 5.5, qty: 7, printType: 'سلك سكرين', silkExtraPerUnit: 0 },
    { sellPrice: 22.2, qty: 250, printType: 'سادة', silkExtraPerUnit: 5 },
    { sellPrice: 1.99, qty: 999, printType: 'سلك سكرين', silkExtraPerUnit: 5 },
    { sellPrice: 10, qty: 1, printType: 'سادة', silkExtraPerUnit: 5 },
    { sellPrice: 9.99, qty: 123, printType: 'سلك سكرين', silkExtraPerUnit: 2.5 },
  ];
  for (const item of cases) {
    assert.equal(pricing.readyStockTotal(item), browserReadyStockTotal(item), JSON.stringify(item));
  }
});

test('السعر المخصص مطابق للصفحة على 12 مقاس وتكلفة وهامش', () => {
  const costFields = pricing.COST_FIELDS;
  for (const [paperCost, extras, qty, margin] of SPECS) {
    const costParts = { cost_paper: paperCost };
    costFields.forEach((key, index) => { costParts[key] = extras[index] || 0; });
    const server = pricing.customPricing({ costParts, marginPct: margin, qty });
    const browser = browserCustomTotal({ paperCost, extras, qty, margin });
    assert.equal(server.totalPrice, browser, `spec ${JSON.stringify([paperCost, extras, qty, margin])}`);
  }
});

test('السعر المخصص بيستخدم هامش 35% لو الهامش مش متبعت', () => {
  const result = pricing.customPricing({ costParts: { cost_paper: 1000 }, qty: 100 });
  assert.equal(result.marginPct, 35);
  assert.equal(result.totalPrice, 1350);
});

test('فرق القرش هو الحد: أقل منه مقبول وأكبر منه تنبيه', () => {
  assert.equal(pricing.differs(100, 100.01), false);
  assert.equal(pricing.differs(100, 100.02), true);
  assert.equal(pricing.differs(100, 99.99), false);
});

test('توزيع المبلغ على الأصناف مجموعُه المبلغ بالظبط', () => {
  assert.deepEqual(pricing.allocateProportional([100, 200, 300], 1000), [166.67, 333.33, 500]);
  assert.deepEqual(pricing.allocateProportional([1, 1, 1], 100), [33.33, 33.33, 33.34]);
  assert.deepEqual(pricing.allocateProportional([0, 0, 0], 90), [30, 30, 30]);
  assert.deepEqual(pricing.allocateProportional([], 90), []);
});

test('إجمالي وعربون الأوردر بيتوزعوا على الأصناف بدون أي فرق تقريب', () => {
  const cases = [
    { weights: [250, 750], groupTotal: 1000, groupPaid: 300 },
    { weights: [1234.56, 2345.67, 3456.78], groupTotal: 7037.01, groupPaid: 2111.1 },
    { weights: [0.1, 0.2, 0.7], groupTotal: 100, groupPaid: 33.33 },
    { weights: [500, 500, 500], groupTotal: 1000, groupPaid: 1000 },
    { weights: [1, 1, 1, 1, 1, 1, 1], groupTotal: 10000, groupPaid: 0 },
  ];
  for (const item of cases) {
    const shares = pricing.itemAllocations(item);
    const totalSum = Number(shares.reduce((s, r) => s + r.total, 0).toFixed(2));
    const paidSum = Number(shares.reduce((s, r) => s + r.paid, 0).toFixed(2));
    assert.equal(totalSum, item.groupTotal, JSON.stringify(item));
    assert.equal(paidSum, Number(Math.min(item.groupPaid, item.groupTotal).toFixed(2)), JSON.stringify(item));
    for (const share of shares) {
      assert.ok(share.paid <= share.total + 1e-9, 'paid must never exceed the item total');
      assert.ok(share.remaining >= 0);
    }
  }
});

test('العربون مبيزيدش عن إجمالي الأوردر', () => {
  const shares = pricing.itemAllocations({ weights: [100, 100], groupTotal: 200, groupPaid: 500 });
  assert.equal(Number(shares.reduce((s, r) => s + r.paid, 0).toFixed(2)), 200);
});

test('الأوردر المرتجع متبقي فيه صفر مع الاحتفاظ بالإجمالي والمدفوع', () => {
  const shares = pricing.itemAllocations({ weights: [600, 400], groupTotal: 1000, groupPaid: 400, status: 'مرتجع' });
  assert.equal(shares.reduce((s, r) => s + r.remaining, 0), 0);
  assert.equal(shares.reduce((s, r) => s + r.total, 0), 1000);
  assert.equal(Number(shares.reduce((s, r) => s + r.paid, 0).toFixed(2)), 400);
});
