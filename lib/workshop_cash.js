'use strict';

// ---------------------------------------------------------------------------
// خزنة الورشة داخل سيولة المصنع (v10.8)
//
// القرار: الورشة مش خزنة منفصلة. كل حركة في دفتر خزنة الورشة بتتحسب مرة واحدة
// في رقم السيولة الواحد، سواء كانت داخل أو خارج.
//
// قاعدة منع العد المزدوج:
//   - التحويل من المصنع للورشة بيتسجل في المصنع كحركة خارجة (مصروف أو حركة
//     سيولة)، وبيتسجل في الورشة كـ capital_in داخلة. الحركتين على اتجاهين
//     متضادين فبيتقاصّوا (صافي صفر) — كل واحدة اتحسبت مرة واحدة بس.
//   - اللي بيتحسب مرتين فعلاً هو نفس الحركة مسجلة في الجدولين بنفس الاتجاه
//     (مثلاً مصروف ورشة متسجل كمان في مصاريف المصنع). عشان كده في دالة
//     reconciliation تحت بتدور على الحالات دي وترجّعها بالاسم بدل ما تسيبها.
// ---------------------------------------------------------------------------

const { roundMoney } = require('./accounting_rules');

function num(value, fallback = 0) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function emptySummary() {
  return {
    available: false,
    rows: 0,
    net: 0,
    inflows: 0,
    outflows: 0,
    capitalIn: 0,
    capitalOut: 0,
    productionIn: 0,
    payouts: 0,
    advances: 0,
    costs: 0,
    adjustments: 0,
  };
}

// نفس شكل فلتر التاريخ المستخدم في باقي الحسابات: ' AND entry_date>=? AND entry_date<=?'
function buildDateFilter(from = '', to = '') {
  const params = [];
  let sql = '';
  const cleanFrom = String(from || '').trim();
  const cleanTo = String(to || '').trim();
  if (cleanFrom) { sql += ' AND COALESCE(entry_date,\'\')>=?'; params.push(cleanFrom); }
  if (cleanTo) { sql += ' AND COALESCE(entry_date,\'\')<=?'; params.push(cleanTo); }
  return { sql, params };
}

const SUMMARY_SQL = (filterSql) => `SELECT
    COUNT(*) AS rows_count,
    COALESCE(SUM(CASE WHEN delta>0 THEN delta ELSE 0 END),0) AS inflows,
    COALESCE(SUM(CASE WHEN delta<0 THEN -delta ELSE 0 END),0) AS outflows,
    COALESCE(SUM(CASE WHEN entry_kind='capital_in' THEN amount ELSE 0 END),0) AS capital_in,
    COALESCE(SUM(CASE WHEN entry_kind='capital_out' THEN amount ELSE 0 END),0) AS capital_out,
    COALESCE(SUM(CASE WHEN entry_kind='production_in' THEN amount ELSE 0 END),0) AS production_in,
    COALESCE(SUM(CASE WHEN entry_kind='payout' THEN amount ELSE 0 END),0) AS payouts,
    COALESCE(SUM(CASE WHEN entry_kind='advance' THEN amount ELSE 0 END),0) AS advances,
    COALESCE(SUM(CASE WHEN entry_kind IN ('cost','material','expense') THEN amount ELSE 0 END),0) AS costs,
    COALESCE(SUM(CASE WHEN entry_kind IN ('adjust_in','adjust_out') THEN amount ELSE 0 END),0) AS adjustments,
    COALESCE(SUM(delta),0) AS net
  FROM workshop_cash_ledger WHERE 1=1${filterSql}`;

// getAsync: أي دالة بتنفذ استعلام واحد وترجع صف.
async function summarizeWorkshopCash(getAsync, { from = '', to = '' } = {}) {
  const filter = buildDateFilter(from, to);
  let row = null;
  try {
    row = await getAsync(SUMMARY_SQL(filter.sql), filter.params);
  } catch (_) {
    return emptySummary(); // قاعدة بيانات قديمة لسه فيها جدول الورشة
  }
  if (!row) return emptySummary();
  return {
    available: true,
    rows: num(row.rows_count),
    net: roundMoney(num(row.net)),
    inflows: roundMoney(num(row.inflows)),
    outflows: roundMoney(num(row.outflows)),
    capitalIn: roundMoney(num(row.capital_in)),
    capitalOut: roundMoney(num(row.capital_out)),
    productionIn: roundMoney(num(row.production_in)),
    payouts: roundMoney(num(row.payouts)),
    advances: roundMoney(num(row.advances)),
    costs: roundMoney(num(row.costs)),
    adjustments: roundMoney(num(row.adjustments)),
  };
}

module.exports = { summarizeWorkshopCash, buildDateFilter, emptySummary };
