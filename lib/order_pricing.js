'use strict';

// تسعير الأوردر على السيرفر (v10.7).
// -----------------------------------------------------------------------------
// الغرض: الرقم اللي بيتحفظ في orders.total_price ما يبقاش مبنيًا على المتصفح
// لوحده. السيرفر بيعيد نفس الحساب اللي الصفحة بتعمله، ويقارن. لو فيه فرق أكبر
// من قرش، السيرفر يحفظ رقمه هو ويسجل تنبيه في فحص النظام بدل ما يرفض الأوردر.
//
// القواعد دي منسوخة حرفيًا من:
//  - add_order.html  suggestReadyStockSaleTotal()  (الأوردر من المخزن الجاهز)
//  - calculator.html renderSummary()               (الأوردر المخصص)
// أي تغيير في الصفحتين لازم يتعمل هنا كمان، وtests/order_pricing.test.js هو
// اللي بيثبت إن الاتنين لسه متطابقين.

const { roundMoney } = require('./accounting_rules');

const PRICE_TOLERANCE = 0.01;

// نفس ترتيب الحقول في calculator.html renderSummary()
const COST_FIELDS = Object.freeze([
  'cost_cut',
  'cost_print',
  'cost_zinc',
  'cost_design',
  'cost_other',
  'cost_hand',
  'cost_hand_fix',
  'cost_make',
  'cost_lamination',
  'cost_breaking',
  'cost_stretch',
]);

const DEFAULT_PROFIT_MARGIN = 35;

function toNumber(value, fallback = 0) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function round4(value) {
  return Math.round((toNumber(value) + Number.EPSILON) * 10000) / 10000;
}

// سعر الأوردر من المخزن الجاهز: سعر بيع الشنطة × الكمية، وزائد سلك سكرين لو موجود.
function readyStockTotal({ sellPrice = 0, qty = 0, printType = '', silkExtraPerUnit = 0 } = {}) {
  const quantity = Math.max(0, toNumber(qty));
  const unitPrice = Math.max(0, toNumber(sellPrice));
  let total = unitPrice * quantity;
  if (String(printType || '').trim() === 'سلك سكرين') {
    total += quantity * Math.max(0, toNumber(silkExtraPerUnit));
  }
  return roundMoney(total);
}

// سعر الأوردر المخصص، بنفس خطوات calculator.html:
//   totalCost = paperCost + extras
//   unitCost  = totalCost / qty        (4 منازل)
//   sellUnit  = unitCost × (1 + margin/100)  (4 منازل)
//   total     = sellUnit × qty         (قرشين)
function customPricing({ costParts = {}, marginPct = DEFAULT_PROFIT_MARGIN, qty = 0 } = {}) {
  const paperCost = Math.max(0, toNumber(costParts?.cost_paper));
  const extrasCost = COST_FIELDS.reduce((sum, key) => sum + toNumber(costParts?.[key]), 0);
  const totalCost = Number((paperCost + extrasCost).toFixed(2));
  const quantity = Math.max(0, toNumber(qty));
  const unitCost = quantity > 0 ? round4(totalCost / quantity) : 0;
  const rawMargin = toNumber(marginPct, DEFAULT_PROFIT_MARGIN);
  const margin = Number.isFinite(rawMargin) ? rawMargin : DEFAULT_PROFIT_MARGIN;
  const sellUnit = round4(unitCost * (1 + margin / 100));
  return {
    paperCost: roundMoney(paperCost),
    extrasCost: roundMoney(extrasCost),
    totalCost: roundMoney(totalCost),
    unitCost,
    sellUnit,
    marginPct: margin,
    totalPrice: roundMoney(sellUnit * quantity),
  };
}

function differs(a, b, tolerance = PRICE_TOLERANCE) {
  return Math.abs(roundMoney(a) - roundMoney(b)) > tolerance + 1e-9;
}

// توزيع مبلغ على أصناف الأوردر بنسبة وزن كل صنف، مع جعل آخر صنف يمتص فرق
// التقريب، وبكده مجموع التوزيع = المبلغ بالظبط (مش قرابة).
function allocateProportional(weights = [], amount = 0) {
  const list = Array.isArray(weights) ? weights.map((w) => Math.max(0, toNumber(w))) : [];
  const total = roundMoney(Math.max(0, toNumber(amount)));
  if (!list.length) return [];
  const sumWeights = list.reduce((sum, w) => sum + w, 0);
  const useWeights = sumWeights > 0 ? list : list.map(() => 1);
  const sumUse = useWeights.reduce((sum, w) => sum + w, 0);
  const out = [];
  let assigned = 0;
  for (let index = 0; index < useWeights.length; index += 1) {
    const isLast = index === useWeights.length - 1;
    const share = isLast
      ? roundMoney(total - assigned)
      : roundMoney((total * useWeights[index]) / sumUse);
    out.push(Math.max(0, share));
    assigned = roundMoney(assigned + Math.max(0, share));
  }
  return out;
}

// توزيع إجمالي الأوردر والعربون على أصنافه.
// weights = سعر كل صنف لوحده قبل أي توزيع (اللي جاي من الشاشة).
function itemAllocations({ weights = [], groupTotal = 0, groupPaid = 0, status = '' } = {}) {
  const total = roundMoney(Math.max(0, toNumber(groupTotal)));
  const paid = roundMoney(Math.min(Math.max(0, toNumber(groupPaid)), total));
  const returned = String(status || '').trim() === 'مرتجع';
  const totalShares = allocateProportional(weights, total);
  const paidShares = allocateProportional(totalShares.length ? totalShares : weights, paid);
  return totalShares.map((share, index) => {
    const paidShare = Math.max(0, Math.min(share, paidShares[index] || 0));
    return {
      total: share,
      paid: paidShare,
      remaining: returned ? 0 : roundMoney(Math.max(0, share - paidShare)),
    };
  });
}

module.exports = {
  PRICE_TOLERANCE,
  COST_FIELDS,
  DEFAULT_PROFIT_MARGIN,
  readyStockTotal,
  customPricing,
  differs,
  allocateProportional,
  itemAllocations,
};
