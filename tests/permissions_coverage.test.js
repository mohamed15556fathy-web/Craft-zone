'use strict';

// ---------------------------------------------------------------------------
// كل مسار في النظام لازم يكون محمي بصلاحية من الكتالوج (v10.21)
//
// الغلطة اللي اتعملت قبل كده: مسارات /users و /save-user و /delete-user كانت
// بـ authRequired بس، يعني أي مستخدم مسجل يقدر يقرأ ويعمل ويحذف مستخدمين من
// غير ما الصفحة تبانله. الاختبار ده بيمشي على كل مسار وبيتأكد إنه إما:
//   • متحمي بـ requirePerm/requireAnyPerm بمفتاح موجود في الكتالوج، أو
//   • متحمي بميدلوير محلي (canView/canManage...) عرّفناه من الكتالوج، أو
//   • في القائمة المسموحة تحت (مسارات ذاتية/عامة) ومكتوب سبب استثنائها.
// ---------------------------------------------------------------------------

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const catalog = require(path.join(root, 'lib', 'permissions_catalog'));
const KEYS = new Set(catalog.KEYS);

// مسارات مسموح لها بـ authRequired بس — كل واحد ليه سبب مكتوب.
const SELF_SERVICE = new Set([
  'GET /trader/me', 'POST /trader/price', 'GET /trader/bags', 'GET /trader/options',
  'GET /trader/summary', 'GET /trader/orders', 'GET /trader/payments', 'GET /trader/payment-file/:id',
  'POST /trader/quote', 'POST /trader/order-request', 'GET /trader/design/:id',
  'POST /set-theme', 'POST /logout', 'POST /session-refresh', 'GET /session-refresh',
  'POST /change-my-password', // الجلسة الحالية فقط، ويتأكد من كلمة السر الحالية.
  'GET /current-user', 'GET /auth/me', 'GET /session-settings', 'POST /session-ping',
  'POST /session-location', 'GET /permissions-catalog',
  // قوائم مشتركة بتغذي الفورمات والقوائم المنسدلة؛ كل مستخدم بيشوفها بعد ما
  // يكون عدّى صلاحية الصفحة اللي بتستخدمها.
  'GET /customers-list', 'GET /active-users-lite', 'GET /dashboard-data', 'GET /low-stock',
  'GET /dashboard-summary', 'GET /users-dashboard-lite', 'GET /quick-links', 'GET /store-sync-status',
  'GET /data-revision', // إشارة تحديث عامة لحسابات المصنع فقط، لا تحتوي بيانات السجلات.
  // كتالوج القوائم المنسدلة (حالات/أنواع/ألوان/أولويات) لأي مستخدم مسجل:
  // أسماء عرض بس، والمصدر جدول القوائم نفسه.
  'GET /app-lists',
]);

const PUBLIC = new Set([
  'GET /health', 'GET /healthz', 'POST /login', 'GET /app-download',
  'GET /favicon.ico', // تحويل إلى أيقونة ستاتيك عامة؛ لا يقرأ قاعدة البيانات.
  // صفحات HTML ستاتيك: مجرد هيكل فاضي، كل بياناتها بتيجي من APIs محمية،
  // وصفحة الدخول نفسها لازم تتفتح من غير تسجيل.
  'GET /', 'GET /:filename',
  // ملف محمي: يشتغل بـ توكن تحميل لمرة واحدة صادر من مسار محمي، أو بجلسة.
  'GET /protected-file/:bucket/:name',
]);

const FILES = ['server.js', 'module_workshop.js', 'module_traders_finance.js', 'module_partners_equity.js', 'module_health.js'];

// ميدلوير محلي في الموديولات بيعرّف نفسه من requirePerm/requireAnyPerm
function localGuards(src) {
  const map = new Map();
  const re = /const\s+(can[A-Z][A-Za-z0-9_]*)\s*=\s*(requirePerm|requireAnyPerm)\(([^)]*)\)/g;
  let m;
  while ((m = re.exec(src)) !== null) map.set(m[1], m[3]);
  // أسماء بديلة: const canPay = canApprove; — بنفكها لحد ما توصل للمفاتيح
  const aliasRe = /const\s+(can[A-Z][A-Za-z0-9_]*)\s*=\s*(can[A-Z][A-Za-z0-9_]*)\s*;/g;
  for (let pass = 0; pass < 5; pass += 1) {
    let am;
    aliasRe.lastIndex = 0;
    while ((am = aliasRe.exec(src)) !== null) {
      if (map.has(am[2]) && !map.has(am[1])) map.set(am[1], map.get(am[2]));
    }
  }
  return map;
}

function routes() {
  const out = [];
  for (const file of FILES) {
    const src = fs.readFileSync(path.join(root, file), 'utf8');
    const guards = localGuards(src);
    const re = /app\.(get|post|put|patch|delete)\(\s*(['"])([^'"]+)\2\s*,/g;
    let m;
    while ((m = re.exec(src)) !== null) {
      const method = m[1].toUpperCase();
      const route = m[3];
      const tail = src.slice(re.lastIndex, re.lastIndex + 600);
      const handlerIdx = tail.search(/\basync\s*\(|\basync\s+function|\bfunction\s*\(|\(req\s*,/);
      const chain = handlerIdx >= 0 ? tail.slice(0, handlerIdx) : tail.slice(0, 300);
      out.push({ file, method, route, chain, guards });
    }
  }
  return out;
}

test('كل مسار متحمي بصلاحية من الكتالوج أو مستثنى بسبب مكتوب', () => {
  const all = routes();
  assert.ok(all.length > 250, 'عدد المسارات قليل: ' + all.length);
  const unguarded = [];
  for (const r of all) {
    const id = `${r.method} ${r.route}`;
    if (PUBLIC.has(id) || SELF_SERVICE.has(id)) continue;
    const perms = [...r.chain.matchAll(/require(?:Any)?Perm\(([^)]*)\)/g)].flatMap((mm) =>
      mm[1].split(',').map((s) => s.trim().replace(/^'|'$/g, '')).filter((s) => s.startsWith('perm_'))
    );
    const locals = (r.chain.match(/\bcan[A-Z][A-Za-z0-9_]*\b/g) || []).filter((n) => r.guards.has(n));
    const localPerms = locals.flatMap((n) =>
      r.guards.get(n).split(',').map((s) => s.trim().replace(/^'|'$/g, '')).filter((s) => s.startsWith('perm_'))
    );
    const keys = [...perms, ...localPerms];
    // requireAdmin: أقوى حارس (أدمن/سوبر أدمن) — مسموح بدل مفتاح.
    const adminOnly = /\brequireAdmin\b/.test(r.chain);
    if (!keys.length && !adminOnly) { unguarded.push(id + '  [' + r.file + ']'); continue; }
    for (const key of keys) {
      assert.ok(KEYS.has(key), `المفتاح ${key} مستخدم في ${id} ومش موجود في الكتالوج`);
    }
  }
  assert.deepEqual(unguarded, [], 'مسارات من غير صلاحية:\n' + unguarded.join('\n'));
});

test('صفحة المستخدمين متزامنة مع الكتالوج', () => {
  const html = fs.readFileSync(path.join(root, 'users.html'), 'utf8');
  for (const item of catalog.ITEMS) {
    assert.ok(html.includes(`${item.key}:{title:`), `الصلاحية ${item.key} مش موجودة في users.html — شغّل scripts/build_permissions.js`);
    assert.ok(html.includes(item.label), `اسم الصلاحية "${item.label}" مش مطابق في users.html`);
  }
  for (const group of catalog.GROUPS) {
    assert.ok(html.includes(group.title), `القسم "${group.title}" مش موجود في users.html`);
  }
});

test('كل صلاحية في الكتالوج ليها بديل واضح أو مفيش (ومفيش سلسلة مكسورة)', () => {
  for (const item of catalog.ITEMS) {
    if (item.fallback) assert.ok(KEYS.has(item.fallback), `${item.key} بيرجع لمفتاح مش موجود: ${item.fallback}`);
    const chain = catalog.fallbackChain(item.key);
    assert.ok(chain.length <= 5, `${item.key} سلسلة بدائل طويلة أوى`);
  }
});
