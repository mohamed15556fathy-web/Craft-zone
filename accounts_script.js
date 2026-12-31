const token = localStorage.getItem("token");
const user = JSON.parse(localStorage.getItem("user") || "null");
if (!token || !user) location.href = "login.html";
if (
  user.username !== "admin" &&
  user.role !== "super_admin" &&
  !Number(user.perm_view_accounts || 0)
)
  location.href = "index.html";
const expensesOnly = user.role === "operation";
const isFullAdmin = user.username === "admin" || user.role === "super_admin";
const canViewFinancialTotals =
  isFullAdmin || Number(user.perm_view_financial_totals || 0);
const canViewCurrentCashTotal =
  isFullAdmin || Number(user.perm_view_current_cash_total || 0);
const canViewInventoryTotalValue =
  isFullAdmin || Number(user.perm_view_inventory_total_value || 0);
const canViewAssetsTotal =
  isFullAdmin || Number(user.perm_view_assets_total || 0);
const canViewCashFlowTotals =
  isFullAdmin || Number(user.perm_view_cash_flow_totals || 0);
let editingExpenseId = null,
  editingPartnerWithdrawalId = null,
  expensesRows = [],
  salesRows = [],
  purchasesRows = [],
  cashRows = [],
  partnerWithdrawalRows = [],
  accountsSummary = {},
  cashSummary = {},
  currentDetailsCard = "";
// أسماء الشركاء بتيجي من جدول financial_partners، مفيش اسم متثبت في الكود.
let PARTNER_OPTIONS = [];
async function loadPartnerOptions() {
  try {
    const payload = await authFetch("/financial-partners");
    const rows = Array.isArray(payload) ? payload : (payload?.active_partners || payload?.partners || []);
    const names = rows.map((r) => normalizePartnerName(r?.name || "")).filter(Boolean);
    PARTNER_OPTIONS = names;
    window.PARTNER_OPTIONS = names;
    if (typeof renderPartnerDashboard === "function") { renderPartnerDashboard(); renderPartnerTable(); }
  } catch (_) { PARTNER_OPTIONS = []; }
}
let activePartnerFilter = "all";
function authFetch(url, opts = {}) {
  opts.headers = Object.assign({}, opts.headers || {}, {
    Authorization: "Bearer " + token,
  });
  return fetch(url, opts).then(async (r) => {
    const data = await r.json().catch(() => ({}));
    if (r.status === 401) {
      localStorage.clear();
      location.href = "login.html";
      throw new Error("unauthorized");
    }
    if (!r.ok) throw new Error(data.error || "error");
    return data;
  });
}
function money(v) {
  return (
    Number(v || 0).toLocaleString("en-US", { maximumFractionDigits: 2 }) + " ج"
  );
}
function esc(v) {
  return String(v ?? "").replace(
    /[&<>"']/g,
    (m) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        m
      ],
  );
}
function normalizePartnerName(v = "") {
  const name = String(v || "")
    .trim()
    .replace(/\s+/g, " ");
  if (!name) return "";
  if (name.includes("محمد")) return "محمد";
  return name;
}
function isPartnerOption(name = "") {
  return PARTNER_OPTIONS.includes(normalizePartnerName(name));
}
function todayStr() {
  return new Date().toISOString().slice(0, 10);
}
function monthStr() {
  return todayStr().slice(0, 7);
}
function partnerRowsBy(name = "all") {
  const target = normalizePartnerName(name);
  return partnerWithdrawalRows.filter((r) =>
    target === "all" ? true : normalizePartnerName(r.partner_name) === target,
  );
}
function partnerStats(name) {
  const rows = partnerRowsBy(name);
  const total = rows.reduce((a, r) => a + Number(r.amount || 0), 0);
  const todayTotal = rows
    .filter((r) => String(r.withdrawal_date || "").slice(0, 10) === todayStr())
    .reduce((a, r) => a + Number(r.amount || 0), 0);
  const monthTotal = rows
    .filter((r) => String(r.withdrawal_date || "").slice(0, 7) === monthStr())
    .reduce((a, r) => a + Number(r.amount || 0), 0);
  const last =
    rows
      .slice()
      .sort(
        (a, b) =>
          String(b.withdrawal_date || "").localeCompare(
            String(a.withdrawal_date || ""),
          ) || Number(b.id || 0) - Number(a.id || 0),
      )[0] || null;
  return {
    name: normalizePartnerName(name),
    rows,
    total,
    count: rows.length,
    todayTotal,
    monthTotal,
    lastDate: last?.withdrawal_date || "-",
    lastAmount: Number(last?.amount || 0),
  };
}
function selectPartner(name) {
  const normalized = normalizePartnerName(name) || PARTNER_OPTIONS[0];
  partner_name.value = normalized;
  if (typeof selectedPartnerLabel !== "undefined" && selectedPartnerLabel)
    selectedPartnerLabel.textContent = "الشريك المحدد: " + normalized;
  if (typeof partnerQuickSelect !== "undefined" && partnerQuickSelect) {
    partnerQuickSelect
      .querySelectorAll(".partner-choice-btn")
      .forEach((btn) =>
        btn.classList.toggle(
          "active",
          normalizePartnerName(btn.textContent) === normalized,
        ),
      );
  }
}
function renderPartnerFilterTabs() {
  if (typeof partnerFilterTabs === "undefined" || !partnerFilterTabs) return;
  const allTotal = partnerWithdrawalRows.reduce(
    (a, r) => a + Number(r.amount || 0),
    0,
  );
  const tabs = [
    { key: "all", label: "الكل", total: allTotal },
    ...PARTNER_OPTIONS.map((name) => ({
      key: name,
      label: name,
      total: partnerStats(name).total,
    })),
  ];
  partnerFilterTabs.innerHTML = tabs
    .map(
      (tab) =>
        `<button type="button" class="partner-filter-btn ${activePartnerFilter === tab.key ? "active" : ""}" onclick="setPartnerFilter('${tab.key}')">${esc(tab.label)} <small>(${money(tab.total)})</small></button>`,
    )
    .join("");
}
function setPartnerFilter(name = "all") {
  activePartnerFilter = name || "all";
  renderPartnerFilterTabs();
  renderPartnerTable();
}
function qs() {
  const p = new URLSearchParams();
  if (fromDate.value) p.set("from", fromDate.value);
  if (toDate.value) p.set("to", toDate.value);
  const s = p.toString();
  return s ? "?" + s : "";
}
function toggleFilterPanel() {
  filterPanel.classList.toggle("hidden");
}
function clearDateFilter() {
  fromDate.value = "";
  toDate.value = "";
  reloadAll();
}
function toggleCashLog() {
  cashLogWrap.classList.toggle("hidden");
  if (!cashLogWrap.classList.contains("hidden")) loadCashLog();
}
function toggleExpenseLog() {
  expenseLogWrap.classList.toggle("hidden");
  if (!expenseLogWrap.classList.contains("hidden")) loadExpenses();
}
function toggleCostLog() {
  costLogWrap.classList.toggle("hidden");
  if (!costLogWrap.classList.contains("hidden")) loadCosts();
}
function toggleSalesLog() {
  salesLogWrap.classList.toggle("hidden");
  if (!salesLogWrap.classList.contains("hidden")) loadSales();
}
function togglePurchasesLog() {
  purchasesLogWrap.classList.toggle("hidden");
  if (!purchasesLogWrap.classList.contains("hidden")) loadPurchases();
}
function togglePartnerLog() {
  partnerLogWrap.classList.toggle("hidden");
  if (!partnerLogWrap.classList.contains("hidden")) loadPartnerWithdrawals();
}
function activateCard(type) {
  document
    .querySelectorAll("[data-card]")
    .forEach((el) => (el.style.borderColor = "var(--border)"));
  const active = document.querySelector(`[data-card=\"${type}\"]`);
  if (active) active.style.borderColor = "var(--cyan)";
  currentDetailsCard = type;
}
function closeDetails() {
  const detailsEl = document.getElementById("detailsPanel");
  const cashEl = document.getElementById("cashPanel");
  if (detailsEl) detailsEl.classList.add("hidden");
  if (cashEl) cashEl.classList.add("hidden");
  document
    .querySelectorAll("[data-card]")
    .forEach((el) => (el.style.borderColor = "var(--border)"));
  currentDetailsCard = "";
}
function canOpenDetails(type) {
  if (type === "expenses") return true;
  if (type === "cash") return canViewCurrentCashTotal;
  if (type === "inventory") return canViewInventoryTotalValue;
  if (type === "assets") return canViewAssetsTotal;
  if (type === "inflows" || type === "outflows") return canViewCashFlowTotals;
  return canViewFinancialTotals;
}
async function delCashAdjustment(id) {
  if (!confirm("حذف حركة السيولة؟")) return;
  await authFetch("/cash-adjustments/" + Number(id), { method: "DELETE" });
  await loadCash();
  await loadCashLog();
  currentDetailsCard = "";
  showDetails("cash");
}
function detailsTable(headers, rows) {
  return `<div style=\"overflow:auto\"><table><thead><tr>${headers.map((h) => `<th>${h}</th>`).join("")}</tr></thead><tbody>${rows.length ? rows.map((row) => `<tr>${row.map((cell) => `<td>${cell}</td>`).join("")}</tr>`).join("") : `<tr><td colspan=\"${headers.length}\">لا توجد بيانات</td></tr>`}</tbody></table></div>`;
}
async function showDetails(type) {
  if (!canOpenDetails(type)) {
    return;
  }
  const detailsEl = document.getElementById("detailsPanel");
  const cashEl = document.getElementById("cashPanel");
  if (
    currentDetailsCard === type &&
    detailsEl &&
    !detailsEl.classList.contains("hidden")
  ) {
    closeDetails();
    return;
  }
  activateCard(type);
  if (detailsEl) detailsEl.classList.remove("hidden");
  if (cashEl) cashEl.classList.toggle("hidden", type !== "cash");
  detailsTitle.textContent = "التفاصيل";
  detailsNote.textContent = "";
  if (type === "cash") {
    detailsTitle.textContent = "سجل السيولة الحالية";
    detailsNote.textContent = "أي تعديل على السيولة بيتسجل هنا";
    await loadCashLog();
    detailsContent.innerHTML = `<div style=\"overflow:auto\"><table><thead><tr><th>التاريخ</th><th>العملية</th><th>المبلغ</th><th>فرق التعديل</th><th>قبل</th><th>بعد</th><th>السبب</th><th>ملاحظات</th><th>بواسطة</th><th>تحكم</th></tr></thead><tbody>${cashRows.length ? cashRows.map((r) => `<tr><td>${r.adjustment_date || ""}</td><td>${cashActionLabel(r.action_type)}</td><td>${money(r.amount)}</td><td>${money(r.delta)}</td><td>${money(r.previous_balance)}</td><td>${money(r.new_balance)}</td><td>${esc(r.reason || "-")}</td><td>${esc(r.note || "-")}</td><td>${esc(r.created_by || "-")}</td><td><button onclick="delCashAdjustment(${r.id})">حذف</button></td></tr>`).join("") : `<tr><td colspan=\"10\">لا توجد تعديلات مسجلة</td></tr>`}</tbody></table></div>`;
    return;
  }
  if (type === "expenses") {
    detailsTitle.textContent = "سجل المصاريف";
    detailsNote.textContent =
      "المصاريف العامة وأي تكاليف مدفوعة أُضيفت من صفحة الحسابات، وكمان دفعات المديونيات اللي بتتسجل من صفحة المديونيات. الورق واليد من المخزن يظلّان تكلفة لكن لا يخرجان كاش جديد إلا وقت الشراء.";
    await loadExpenses();
    detailsContent.innerHTML = `<div style=\"overflow:auto\"><table><thead><tr><th>التاريخ</th><th>النوع</th><th>المبلغ</th><th>مربوط بأوردر</th><th>التفاصيل</th></tr></thead><tbody>${expensesRows.length ? expensesRows.map((r) => `<tr><td>${r.expense_date || ""}</td><td>${esc(Number(r.linked_to_order) === 1 ? fieldLabel(r.order_cost_field) : r.category === "أخرى" ? r.custom_category || "أخرى" : r.category || "")}</td><td>${money(r.amount)}</td><td>${Number(r.linked_to_order) === 1 ? "نعم" : "لا"}</td><td>${Number(r.linked_to_order) === 1 ? `${esc(r.order_display_label || "أوردر #" + (r.order_id || ""))}${r.notes ? `<br><small>${esc(r.notes)}</small>` : ""}` : esc(r.notes || "-")}</td></tr>`).join("") : `<tr><td colspan=\"5\">لا يوجد مصاريف</td></tr>`}</tbody></table></div>`;
    return;
  }
  if (type === "costs") {
    detailsTitle.textContent = "سجل التكاليف";
    detailsNote.textContent =
      "كل تكاليف الأوردرات سواء أثرت على السيولة مباشرة أو كانت استهلاك مخزون.";
    const rows = await authFetch("/get-cost-logs" + qs());
    detailsContent.innerHTML = `<div style=\"overflow:auto\"><table><thead><tr><th>التاريخ</th><th>الأوردر</th><th>البند</th><th>المبلغ</th><th>ملاحظات</th></tr></thead><tbody>${rows.length ? rows.map((r) => `<tr><td>${r.expense_date || ""}</td><td>${costRefLabel(r)}</td><td>${fieldLabel(r.order_cost_field)}</td><td>${money(r.amount)}</td><td>${esc(noteLabel(r.notes, r.order_cost_field) || "-")}</td></tr>`).join("") : `<tr><td colspan=\"5\">لا يوجد تكاليف</td></tr>`}</tbody></table></div>`;
    return;
  }
  if (type === "sales") {
    detailsTitle.textContent = "سجل المبيعات";
    detailsNote.textContent = "المبيعات بعد الخصومات";
    await loadSales();
    detailsContent.innerHTML = `<div style=\"overflow:auto\"><table><thead><tr><th>التاريخ</th><th>الأوردر</th><th>العميل</th><th>المبيعات</th><th>التكاليف</th><th>صافي الربح</th><th>التفاصيل</th></tr></thead><tbody>${salesRows.length ? salesRows.map((r) => `<tr><td>${r.sale_date || ""}</td><td>${costRefLabel(r)}</td><td>${esc(r.customer_name || "-")}</td><td>${money(r.total_sale)}</td><td>${money(r.total_cost)}</td><td>${money(r.net_profit)}</td><td>الحالة: ${esc(r.status || "-")}<br><small>مدفوع: ${money(r.paid_amount)} | متبقي: ${money(r.remaining_amount)}</small></td></tr>`).join("") : `<tr><td colspan=\"7\">لا يوجد مبيعات مسجلة</td></tr>`}</tbody></table></div>`;
    return;
  }
  if (type === "remaining") {
    detailsTitle.textContent = "المتبقي لينا برا";
    detailsNote.textContent =
      "كل اللي لينا برا من الأوردرات الحالية اللي عليها متبقي";
    await loadSales();
    const rows = salesRows.filter((r) => Number(r.remaining_amount || 0) > 0);
    detailsContent.innerHTML = detailsTable(
      ["التاريخ", "الأوردر", "العميل", "المدفوع", "المتبقي", "الحالة"],
      rows.map((r) => [
        r.sale_date || "",
        `#${r.order_display_no || r.order_id || ""}`,
        esc(r.customer_name || "-"),
        money(r.paid_amount),
        money(r.remaining_amount),
        esc(r.status || "-"),
      ]),
    );
    return;
  }
  if (type === "profit") {
    detailsTitle.textContent = "تفاصيل صافي الربح";
    detailsNote.textContent =
      "تكلفة المبيعات من سجل المبيعات وتشمل تكلفة المرتجعات المسجّلة.";
    const actualProfit = Number(
      accountsSummary.actualProfit ?? accountsSummary.totalProfit ?? 0,
    );
    const expectedProfit = Number(accountsSummary.expectedProfit || 0);
    const totalWithExpected = Number(
      accountsSummary.totalProfitWithExpected ?? actualProfit + expectedProfit,
    );
    const profitBeforeExpenses = actualProfit + Number(accountsSummary.totalExpenses || 0);
    const salesCosts = accountsSummary.totalSalesCosts;
    const recordedDifference = salesCosts == null ? 0 : Math.round((profitBeforeExpenses - (Number(accountsSummary.totalSales || 0) - Number(salesCosts))) * 100) / 100;
    detailsContent.innerHTML = detailsTable(
      ["البند", "القيمة"],
      [
        ["إجمالي المبيعات الفعلية", money(accountsSummary.totalSales)],
        ["تكلفة البضاعة المباعة (سجل المبيعات)", salesCosts == null ? "غير متاحة" : money(salesCosts)],
        ...(recordedDifference ? [["فرق مع الربح المسجّل في سجل المبيعات", money(recordedDifference)]] : []),
        ["ربح المبيعات المسجّل قبل المصاريف", money(profitBeforeExpenses)],
        ["إجمالي المصاريف", money(accountsSummary.totalExpenses)],
        ["صافي الربح الفعلي", money(actualProfit)],
        [
          "مبيعات متوقعة للأوردرات المفتوحة",
          money(accountsSummary.expectedProfitSales),
        ],
        [
          "تكاليف متوقعة للأوردرات المفتوحة",
          money(accountsSummary.expectedProfitCosts),
        ],
        [
          "الربح المتوقع",
          `${money(expectedProfit)}<br><small>محسوب على ${Number(accountsSummary.expectedProfitOrdersCount || 0)} أوردر مفتوح قبل التسليم${Number(accountsSummary.expectedProfitItemsCount || 0) > Number(accountsSummary.expectedProfitOrdersCount || 0) ? ` - ${Number(accountsSummary.expectedProfitItemsCount || 0)} صنف` : ""}</small>`,
        ],
        ["صافي الربح بعد المتوقع", money(totalWithExpected)],
        ["إجمالي تكاليف التشغيل (للمتابعة فقط، لا يُخصم هنا)", money(accountsSummary.totalCosts)],
      ],
    );
    return;
  }
  if (type === "inventory") {
    detailsTitle.textContent = "تفاصيل قيمة المخزون";
    detailsNote.textContent = "محسوبة بسعر الشراء داخل المخازن";
    detailsContent.innerHTML = detailsTable(
      ["نوع المخزون", "القيمة"],
      [
        ["الورق", money(cashSummary.paperValue)],
        ["اليد", money(cashSummary.handlesValue)],
        ["الشنط الجاهزة", money(cashSummary.bagsValue)],
        ["الإجمالي", money(cashSummary.totalInventoryValue)],
      ],
    );
    return;
  }
  if (type === "assets") {
    detailsTitle.textContent = "تفاصيل إجمالي الموجودات";
    detailsNote.textContent = "السيولة الحالية + قيمة المخزون";
    detailsContent.innerHTML = detailsTable(
      ["البند", "القيمة"],
      [
        ["رأس المال الافتتاحي", money(cashSummary.openingCapital)],
        ["السيولة الحالية", money(cashSummary.currentCash)],
        ["قيمة المخزون", money(cashSummary.totalInventoryValue)],
        ["إجمالي الموجودات", money(cashSummary.totalAssets)],
      ],
    );
    return;
  }
  if (type === "inflows") {
    detailsTitle.textContent = "تفاصيل إجمالي الداخل";
    detailsNote.textContent = "كل ما دخل للخزنة أو السيولة";
    detailsContent.innerHTML = detailsTable(
      ["مصدر الداخل", "القيمة"],
      [
        [
          "تحصيلات ومبيعات مدفوعة",
          money(
            (cashSummary.totalSalesPaid || 0) +
              (cashSummary.totalReceivablesCollected || 0),
          ),
        ],
        [
          "تعديلات موجبة على السيولة",
          money(Math.max(0, Number(cashSummary.totalAdjustments || 0))),
        ],
        ["الإجمالي", money(cashSummary.totalInflows)],
      ],
    );
    return;
  }
  if (type === "outflows") {
    detailsTitle.textContent = "تفاصيل إجمالي الخارج";
    detailsNote.textContent =
      "كل ما خرج من السيولة فعليًا. تكاليف التشغيل المدفوعة تُحسب من تكاليف الأوردرات نفسها: قص + طباعة + زنكات + تصميم + سلوفان + تكسير + تصنيع + تركيب يد. الورق واليد من المخزن يدخلان ضمن التكاليف لكن لا يخصمان كاش جديد وقت الاستخدام.";
    detailsContent.innerHTML = detailsTable(
      ["مصدر الخارج", "القيمة"],
      [
        ["المشتريات المدفوعة", money(cashSummary.totalPurchases)],
        ["شراء أصول ثابتة", money(cashSummary.fixedAssetPurchases || 0)],
        ["المصاريف العامة", money(cashSummary.totalExpenses)],
        ["قص مدفوع", money(cashSummary.totalCostCutPaid || 0)],
        ["طباعة مدفوعة", money(cashSummary.totalCostPrintPaid || 0)],
        ["سلوفان مدفوع", money(cashSummary.totalCostLaminationPaid || 0)],
        ["زنكات مدفوعة", money(cashSummary.totalCostZincPaid || 0)],
        ["تصميم مدفوع", money(cashSummary.totalCostDesignPaid || 0)],
        ["تكسير مدفوع", money(cashSummary.totalCostBreakingPaid || 0)],
        ["تصنيع مدفوع", money(cashSummary.totalCostMakePaid || 0)],
        ["تركيب يد مدفوع", money(cashSummary.totalCostHandFixPaid || 0)],
        [
          "إجمالي تكاليف التشغيل المدفوعة",
          money(cashSummary.totalOperationalPaid || 0),
        ],
        ["مدفوع ديون", money(cashSummary.totalDebtPaid)],
        ["سحوبات الشركاء", money(cashSummary.totalPartnerDraws || 0)],
        ["الإجمالي", money(cashSummary.totalOutflows)],
        [
          "تسويات سالبة على السيولة (خارج الإجمالي)",
          money(Math.max(0, -Number(cashSummary.totalAdjustments || 0))),
        ],
      ],
    );
    return;
  }
}
function toggleExpenseMode() {
  const linked = linked_to_order.value === "1";
  orderIdWrap.classList.toggle("hidden", !linked);
  orderFieldWrap.classList.toggle("hidden", !linked);
  categoryWrap.classList.toggle("hidden", linked);
  if (linked) {
    customCategoryWrap.classList.add("hidden");
  } else {
    toggleCustomCategory();
  }
}
function toggleCustomCategory() {
  customCategoryWrap.classList.toggle(
    "hidden",
    category.value !== "أخرى" || linked_to_order.value === "1",
  );
}
function fieldLabel(v) {
  const m = {
    cost_cut: "قص",
    cost_print: "طباعة",
    cost_zinc: "زنكات",
    cost_design: "تصميم",
    cost_make: "تصنيع",
    cost_hand: "يد",
    cost_paper: "ورق",
    cost_hand_fix: "تركيب يد",
    cost_forme: "فورمة قديمة",
    cost_lamination: "سلوفان",
    cost_breaking: "تكسير",
    cost_stretch: "استريشة",
    production_order: "أمر تشغيل شنط جاهزة",
    cost_extra: "أخرى",
  };
  return m[v] || v || "";
}
function costRefLabel(r) {
  return r && r.order_id
    ? r.order_display_label || "أوردر #" + r.order_id
    : String(r?.source || "") === "production_order"
      ? "أمر تشغيل #" + (r?.source_ref || "")
      : "-";
}
function noteLabel(v, f) {
  const s = String(v || "");
  return s
    .replace(
      /cost_(cut|print|zinc|design|make|hand|paper|hand_fix|forme|lamination|breaking|stretch)/g,
      (m) => fieldLabel(m),
    )
    .replace(/إضافة تكلفة\s+[^\s]+/g, "إضافة تكلفة " + fieldLabel(f))
    .replace(/تعديل تكلفة\s+[^\s]+/g, "تعديل تكلفة " + fieldLabel(f));
}
function cashActionLabel(mode) {
  return mode === "set"
    ? "تعيين الرصيد"
    : mode === "add"
      ? "زيادة رصيد"
      : "نقصان رصيد";
}
async function loadCash() {
  const summary = await authFetch("/cash-summary" + qs());
  cashSummary = summary || {};
  reportPartialSummary(summary?.summary_errors);
  cashCurrent.innerText = canViewCurrentCashTotal
    ? money(summary.currentCash)
    : "مخفي";
  inventoryValue.innerText = canViewInventoryTotalValue
    ? money(summary.totalInventoryValue)
    : "مخفي";
  assetsValue.innerText = canViewAssetsTotal
    ? money(summary.totalAssets)
    : "مخفي";
  cashInflows.innerText = canViewCashFlowTotals
    ? money(summary.totalInflows)
    : "مخفي";
  cashOutflows.innerText = canViewCashFlowTotals
    ? money(summary.totalOutflows)
    : "مخفي";
  const parts = [];
  // رأس المال الافتتاحي بند ظاهر لوحده جوه السيولة، علشان لو الرقم اتغير يبان سببه.
  if (canViewCurrentCashTotal && Number(summary.openingCapital || 0) > 0) {
    parts.push(`رأس المال الافتتاحي: <b>${money(summary.openingCapital)}</b>`);
  }
  if (canViewFinancialTotals) {
    parts.push(`مشتريات مدفوعة: <b>${money(summary.totalPurchases)}</b>`);
    parts.push(`مصاريف عامة: <b>${money(summary.totalExpenses)}</b>`);
    parts.push(
      `تكاليف مدفوعة من الحسابات: <b>${money(summary.totalOrderExpensesPaid || 0)}</b>`,
    );
    parts.push(
      `مدفوعات للصنايعية/التشغيل: <b>${money(summary.totalPartnerPayments || 0)}</b>`,
    );
    parts.push(
      `سحوبات الشركاء: <b>${money(summary.totalPartnerDraws || 0)}</b>`,
    );
    parts.push(`مدفوع ديون: <b>${money(summary.totalDebtPaid)}</b>`);
    parts.push(
      `تحصيلات ومبيعات مدفوعة: <b>${money(summary.totalSalesPaid + summary.totalReceivablesCollected)}</b>`,
    );
    parts.push(
      `تعديلات السيولة المسجلة: <b>${money(summary.totalAdjustments)}</b>`,
    );
  }
  if (canViewInventoryTotalValue) {
    parts.push(`قيمة الورق: <b>${money(summary.paperValue)}</b>`);
    parts.push(`قيمة اليد: <b>${money(summary.handlesValue)}</b>`);
    parts.push(`قيمة الشنط: <b>${money(summary.bagsValue)}</b>`);
  }
  if (cashBreakdown)
    cashBreakdown.innerHTML = parts.length
      ? parts.join(" | ")
      : "هذه الإجماليات مخفية حسب صلاحيات المستخدم.";
}
async function loadCashLog() {
  cashRows = await authFetch("/cash-adjustments" + qs());
  cashBody.innerHTML = cashRows.length
    ? cashRows
        .map(
          (r) =>
            `<tr><td>${r.adjustment_date || ""}</td><td>${cashActionLabel(r.action_type)}</td><td>${money(r.amount)}</td><td>${money(r.delta)}</td><td>${money(r.previous_balance)}</td><td>${money(r.new_balance)}</td><td>${esc(r.reason || "-")}</td><td>${esc(r.note || "-")}</td><td>${esc(r.created_by || "-")}</td><td><button onclick="delCashAdjustment(${r.id})">حذف</button></td></tr>`,
        )
        .join("")
    : '<tr><td colspan="10">لا توجد تعديلات مسجلة</td></tr>';
}
async function saveCashAdjustment() {
  const cashMode = String(cash_mode.value || "set");
  const cashAmt = Number(String(cash_amount.value || "").replace(/[^0-9.\-]/g, ""));
  if (!(cashAmt > 0)) return alert(cashMode === "set" ? "اكتب الرصيد الجديد" : "اكتب مبلغ صحيح");
  const cashNow = Number(cashSummary?.currentCash || 0);
  const cashAfter = cashMode === "set" ? cashAmt : cashMode === "add" ? cashNow + cashAmt : cashNow - cashAmt;
  const cashLabel = cashMode === "set" ? "تعيين الرصيد إلى" : cashMode === "add" ? "زيادة الرصيد بـ" : "نقصان الرصيد بـ";
  if (!confirm(`${cashLabel} ${money(cashAmt)} — الرصيد الحالي ${money(cashNow)}، هيبقى ${money(cashAfter)}. تنفيذ؟`)) return;
  const body = {
    mode: cash_mode.value,
    amount: cash_amount.value || 0,
    reason: cash_reason.value || "",
    note: cash_note.value || "",
    adjustment_date: cash_date.value || new Date().toISOString().slice(0, 10),
  };
  await authFetch("/cash-adjustments", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  cash_amount.value = "";
  cash_reason.value = "";
  cash_note.value = "";
  cash_mode.value = "set";
  await loadCash();
  cashLogWrap.classList.remove("hidden");
  await loadCashLog();
  currentDetailsCard = "";
  showDetails("cash");
}
async function loadSummary() {
  const d = await authFetch("/accounts-summary" + qs());
  accountsSummary = d || {};
  reportPartialSummary(d?.summary_errors);
  welcome.innerText = `${user.full_name} | ${user.role}`;
  s1.innerText = money(d.totalSales);
  s2.innerText = money(d.totalCosts);
  s3.innerText = money(d.totalExpenses);
  const actualProfit = Number(d.actualProfit ?? d.totalProfit ?? 0);
  const expectedProfit = Number(d.expectedProfit || 0);
  s4.innerHTML =
    money(actualProfit) +
    (expectedProfit
      ? `<br><small style="font-size:11px;color:var(--muted)">متوقع ${money(expectedProfit)}</small>`
      : "");
  s5.innerText = money(d.totalRemaining);
}
async function loadExpenses() {
  expensesRows = await authFetch("/get-expenses" + qs());
  expensesBody.innerHTML = expensesRows.length
    ? expensesRows
        .map((r) => {
          const isDebtAuto =
            String(r.source_type || "").trim() === "debt_payment" &&
            Number(r.is_auto || 0) === 1;
          const controls = isDebtAuto
            ? '<span class="hint">تلقائي من المديونيات</span>'
            : `<button onclick="editExpense(${r.id})">تعديل</button> <button onclick="delExpense(${r.id})">حذف</button>`;
          return `<tr><td>${r.expense_date || ""}</td><td>${Number(r.linked_to_order) === 1 ? fieldLabel(r.order_cost_field) : r.category === "أخرى" ? r.custom_category || "أخرى" : r.category || ""}</td><td>${money(r.amount)}</td><td>${Number(r.linked_to_order) === 1 ? "نعم" : "لا"}</td><td>${Number(r.linked_to_order) === 1 ? `${esc(r.order_display_label || "أوردر #" + (r.order_id || ""))}${r.notes ? `<br><small>${esc(r.notes)}</small>` : ""}` : r.notes || "-"}</td><td>${controls}</td></tr>`;
        })
        .join("")
    : '<tr><td colspan="6">لا يوجد مصاريف</td></tr>';
}
async function loadCosts() {
  const rows = await authFetch("/get-cost-logs" + qs());
  costsBody.innerHTML = rows.length
    ? rows
        .map(
          (r) =>
            `<tr><td>${r.expense_date || ""}</td><td>${costRefLabel(r)}</td><td>${fieldLabel(r.order_cost_field)}</td><td>${money(r.amount)}</td><td>${noteLabel(r.notes, r.order_cost_field) || "-"}</td></tr>`,
        )
        .join("")
    : '<tr><td colspan="5">لا يوجد تكاليف</td></tr>';
}
async function loadSales() {
  salesRows = await authFetch("/get-sales-logs" + qs());
  salesBody.innerHTML = salesRows.length
    ? salesRows
        .map((r) => {
          const extraDeductions = [];
          if (Number(r.shipping_cost || 0) > 0)
            extraDeductions.push(`الشحن ${money(r.shipping_cost || 0)}`);
          if (Number(r.insurance_fee || 0) > 0)
            extraDeductions.push(
              `1% قيمة المنتج ${money(r.insurance_fee || 0)}`,
            );
          if (Number(r.extra_cod_fee || 0) > 0)
            extraDeductions.push(
              `10ج لكل 1000 بيع ${money(r.extra_cod_fee || 0)}`,
            );
          const displayedShipping =
            String(r.status || "").trim() === "تم التسليم"
              ? Number(r.total_deductions || 0)
              : Number(r.shipping_cost || 0);
          return `<tr><td>${r.sale_date || ""}</td><td>${costRefLabel(r)}</td><td>${r.customer_name || "-"}</td><td>${money(r.total_sale)}</td><td>${money(displayedShipping)}<br><small>${String(r.status || "").trim() === "تم التسليم" ? "إجمالي خصومات بوسطة" : "الشحن فقط"}</small></td><td>${money((r.insurance_fee || 0) + (r.extra_cod_fee || 0))}<br><small>${extraDeductions.join(" | ") || "-"}</small></td><td>${money(r.total_cost)}</td><td>${money(r.net_profit)}</td><td>الحالة: ${r.status || "-"}<br><small>إجمالي البيع: ${money(r.gross_sale || 0)} | إجمالي الخصومات: ${money(r.total_deductions || 0)} | مدفوع: ${money(r.paid_amount)} | متبقي: ${money(r.remaining_amount)}</small><br><small>${r.printType || ""}${r.colorSpecs ? ` - ${r.colorSpecs}` : ""}</small></td></tr>`;
        })
        .join("")
    : '<tr><td colspan="9">لا يوجد مبيعات مسجلة</td></tr>';
}
async function loadPurchases() {
  purchasesRows = await authFetch("/accounts-purchases" + qs());
  purchasesBody.innerHTML = purchasesRows.length
    ? purchasesRows
        .map(
          (r) =>
            `<tr><td>${r.purchase_date || ""}</td><td>${r.supplier_name || "-"}</td><td>${r.item_name || "-"}<br><small>${r.item_type || ""} | ${r.quantity || 0} ${r.unit || ""}${Number(r.paper_grammage || 0) > 0 ? ` | ${r.paper_grammage} جم` : ""}</small></td><td>${money(r.total_price)}</td><td>${money(r.paid_amount)}</td><td>${money(r.remaining_amount)}</td><td>${Number(r.stock_applied) === 1 ? (String(r.stock_mode || "existing") === "new" ? "صنف جديد" : "صنف موجود") : "-"}</td></tr>`,
        )
        .join("")
    : '<tr><td colspan="7">لا توجد مشتريات مسجلة</td></tr>';
}
async function loadPartnerWithdrawals() {
  partnerWithdrawalRows = (await authFetch("/partner-withdrawals" + qs())).map(
    (r) => ({
      ...r,
      partner_name:
        normalizePartnerName(r.partner_name) ||
        String(r.partner_name || "").trim(),
    }),
  );
  renderPartnerDashboard();
  renderPartnerFilterTabs();
  renderPartnerTable();
}
function renderPartnerDashboard() {
  if (typeof partnerCards !== "undefined" && partnerCards) {
    partnerCards.innerHTML = PARTNER_OPTIONS.map((name) => {
      const s = partnerStats(name);
      return `<div class="partner-card"><h4>${esc(name)}</h4><div class="big">${money(s.total)}</div><div class="partner-metric-grid"><div class="partner-metric"><small>عدد السحوبات</small><b>${s.count}</b></div><div class="partner-metric"><small>سحب اليوم</small><b>${money(s.todayTotal)}</b></div><div class="partner-metric"><small>سحب الشهر</small><b>${money(s.monthTotal)}</b></div><div class="partner-metric"><small>آخر سحبة</small><b>${s.lastDate === "-" ? "-" : `${esc(s.lastDate)} | ${money(s.lastAmount)}`}</b></div></div></div>`;
    }).join("");
  }
  const allTotal = partnerWithdrawalRows.reduce(
    (a, r) => a + Number(r.amount || 0),
    0,
  );
  if (typeof partnerSummary !== "undefined" && partnerSummary) {
    partnerSummary.innerHTML = partnerWithdrawalRows.length
      ? `<span class="partner-pill">إجمالي السحوبات<b>${money(allTotal)}</b></span>` +
        PARTNER_OPTIONS.map(
          (name) =>
            `<span class="partner-pill">${esc(name)}<b>${money(partnerStats(name).total)}</b></span>`,
        ).join("")
      : '<span class="hint">لا توجد سحوبات شركاء مسجلة حتى الآن</span>';
  }
}
function renderPartnerTable() {
  const rows = partnerRowsBy(activePartnerFilter);
  if (typeof partnerLogTitle !== "undefined" && partnerLogTitle)
    partnerLogTitle.textContent =
      activePartnerFilter === "all"
        ? "سجل سحوبات الشركاء"
        : `سجل سحوبات ${activePartnerFilter}`;
  partnerBody.innerHTML = rows.length
    ? rows
        .map(
          (r) =>
            `<tr><td>${r.withdrawal_date || ""}</td><td>${esc(normalizePartnerName(r.partner_name) || r.partner_name || "-")}</td><td>${money(r.amount)}</td><td>${esc(r.note || "-")}</td><td>${esc(r.created_by || "-")}</td><td><button onclick="editPartnerWithdrawal(${r.id})">تعديل</button> <button onclick="delPartnerWithdrawal(${r.id})">حذف</button></td></tr>`,
        )
        .join("")
    : '<tr><td colspan="6">لا توجد سحوبات لهذا العرض</td></tr>';
}
function partnerPayload() {
  return {
    partner_name: normalizePartnerName(partner_name.value),
    amount: partner_amount.value || 0,
    withdrawal_date: partner_date.value || todayStr(),
    note: partner_note.value.trim(),
  };
}
async function savePartnerWithdrawal() {
  const body = partnerPayload();
  if (!isPartnerOption(body.partner_name)) return alert("اختار شريك نشط");
  if (Number(body.amount || 0) <= 0) return alert("اكتب مبلغ صحيح");
  if (editingPartnerWithdrawalId) {
    await authFetch(
      "/update-partner-withdrawal/" + editingPartnerWithdrawalId,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      },
    );
  } else {
    await authFetch("/save-partner-withdrawal", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
  }
  cancelPartnerEdit();
  partnerLogWrap.classList.remove("hidden");
  await loadPartnerWithdrawals();
  await loadCash();
}
function editPartnerWithdrawal(id) {
  const r = partnerWithdrawalRows.find((x) => x.id === id);
  if (!r) return;
  editingPartnerWithdrawalId = id;
  selectPartner(normalizePartnerName(r.partner_name) || PARTNER_OPTIONS[0]);
  partner_amount.value = r.amount || "";
  partner_date.value = r.withdrawal_date || todayStr();
  partner_note.value = r.note || "";
  savePartnerBtn.innerText = "حفظ التعديل";
  cancelPartnerEditBtn.classList.remove("hidden");
  partnerLogWrap.classList.remove("hidden");
}
function cancelPartnerEdit() {
  editingPartnerWithdrawalId = null;
  selectPartner(PARTNER_OPTIONS[0]);
  partner_amount.value = "";
  partner_date.value = todayStr();
  partner_note.value = "";
  savePartnerBtn.innerText = "حفظ السحبة";
  cancelPartnerEditBtn.classList.add("hidden");
}
async function delPartnerWithdrawal(id) {
  if (!confirm("حذف سحب الشريك؟")) return;
  await authFetch("/delete-partner-withdrawal/" + id, { method: "DELETE" });
  await loadPartnerWithdrawals();
  await loadCash();
}
function payload() {
  return {
    expense_date: new Date().toISOString().slice(0, 10),
    amount: amount.value,
    linked_to_order: linked_to_order.value,
    order_id: order_id.value,
    order_cost_field: order_cost_field.value,
    category: category.value,
    custom_category: custom_category.value,
    notes: notes.value,
  };
}
async function saveExpense() {
  const body = payload();
  if (editingExpenseId) {
    await authFetch("/update-expense/" + editingExpenseId, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
  } else {
    await authFetch("/save-expense", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
  }
  cancelExpenseEdit();
  reloadAll();
}
function editExpense(id) {
  const r = expensesRows.find((x) => x.id === id);
  if (!r) return;
  if (
    String(r.source_type || "").trim() === "debt_payment" &&
    Number(r.is_auto || 0) === 1
  ) {
    alert("دفعات المديونية تتعدل من صفحة المديونيات");
    return;
  }
  editingExpenseId = id;
  linked_to_order.value = String(r.linked_to_order || 0);
  toggleExpenseMode();
  order_id.value = r.order_id || "";
  order_cost_field.value = r.order_cost_field || "cost_cut";
  category.value = r.category || "بنزين";
  custom_category.value = r.custom_category || "";
  amount.value = r.amount || "";
  notes.value = r.notes || "";
  toggleCustomCategory();
  saveExpenseBtn.innerText = "حفظ التعديل";
  cancelEditBtn.classList.remove("hidden");
}
function cancelExpenseEdit() {
  editingExpenseId = null;
  linked_to_order.value = "0";
  order_id.value = "";
  order_cost_field.value = "cost_cut";
  category.value = "بنزين";
  custom_category.value = "";
  amount.value = "";
  notes.value = "";
  saveExpenseBtn.innerText = "حفظ المصروف";
  cancelEditBtn.classList.add("hidden");
  toggleExpenseMode();
  toggleCustomCategory();
}
async function delExpense(id) {
  const r = expensesRows.find((x) => x.id === id);
  if (
    r &&
    String(r.source_type || "").trim() === "debt_payment" &&
    Number(r.is_auto || 0) === 1
  ) {
    alert("دفعات المديونية تتحذف من صفحة المديونيات");
    return;
  }
  if (!confirm("حذف المصروف؟")) return;
  await authFetch("/delete-expense/" + id, { method: "DELETE" });
  reloadAll();
}
function applyTotalsPermissionView() {
  document.querySelectorAll("[data-card]").forEach((el) => {
    const type = el.dataset.card || "";
    if (!canOpenDetails(type)) el.style.display = "none";
  });
  if (!canViewCurrentCashTotal) {
    if (cashPanel) cashPanel.style.display = "none";
    if (cashLogWrap) cashLogWrap.classList.add("hidden");
  }
  if (!canViewFinancialTotals && cashBreakdown)
    cashBreakdown.innerText = "هذه الإجماليات مخفية حسب صلاحيات المستخدم.";
  const hiddenBtns = [
    ...document.querySelectorAll(".header button,.header a"),
  ].filter((el) => {
    const t = el.textContent || "";
    return (
      (!canViewCurrentCashTotal && t.includes("السيولة")) ||
      (!canViewFinancialTotals &&
        (t.includes("التكاليف") ||
          t.includes("المبيعات") ||
          t.includes("المشتريات")))
    );
  });
  hiddenBtns.forEach((el) => (el.style.display = "none"));
}
function applyAccountRoleView() {
  if (!expensesOnly) return;
  welcome.innerText = `${user.full_name} | ${user.role} | مصروفات فقط`;
  const stats = [
    s1,
    s2,
    s4,
    s5,
    cashCurrent,
    inventoryValue,
    assetsValue,
    cashInflows,
    cashOutflows,
  ];
  stats.forEach((el) => (el.parentElement.style.display = "none"));
  if (document.getElementById("cashPanel")) cashPanel.style.display = "none";
  cashLogWrap.classList.add("hidden");
  expenseLogWrap.classList.remove("hidden");
  costLogWrap.classList.add("hidden");
  salesLogWrap.classList.add("hidden");
  purchasesLogWrap.classList.add("hidden");
  const buttons = [...document.querySelectorAll(".header .btn")].filter(
    (btn) =>
      btn.textContent.includes("السيولة") ||
      btn.textContent.includes("التكاليف") ||
      btn.textContent.includes("المبيعات") ||
      btn.textContent.includes("المشتريات"),
  );
  buttons.forEach((btn) => (btn.style.display = "none"));
}
// لو أي نداء فشل كانت الصفحة بتفضل أصفار من غير أي رسالة، فمكانش واضح إن فيه مشكلة.
// دلوقتي بيظهر تنبيه أحمر فيه سبب المشكلة بدل ما تفتكر إن الحسابات فعلاً صفر.
function showAccountsAlert(message) {
  let box = document.getElementById("accountsLoadAlert");
  if (!box) {
    box = document.createElement("div");
    box.id = "accountsLoadAlert";
    box.style.cssText =
      "background:#3f1d2b;border:1px solid #ef4444;color:#fecaca;border-radius:14px;padding:12px 16px;margin-bottom:16px;line-height:1.8;font-weight:700";
    const header = document.querySelector(".header");
    if (header && header.parentNode) header.parentNode.insertBefore(box, header.nextSibling);
    else document.body.prepend(box);
  }
  box.innerHTML = message;
  box.style.display = "";
}
function clearAccountsAlert() {
  const box = document.getElementById("accountsLoadAlert");
  if (box) box.style.display = "none";
}
function reportAccountsLoadError(label, error) {
  const reason = esc(error?.message || error || "خطأ غير معروف");
  showAccountsAlert(
    `⚠️ تعذّر تحميل ${esc(label)} — الأرقام الظاهرة مش حقيقية.<br><small style="font-weight:400">السبب: ${reason}</small><br><small style="font-weight:400">جرّب تحديث الصفحة، ولو المشكلة فضلت ابعت السبب ده.</small>`,
  );
}
function reportPartialSummary(errors) {
  if (!Array.isArray(errors) || !errors.length) return;
  showAccountsAlert(
    `⚠️ فيه بنود في الحسابات ما اتحسبتش وظهرت صفر:<br><small style="font-weight:400">${errors.map(esc).join("<br>")}</small>`,
  );
}
function reloadAll() {
  clearAccountsAlert();
  loadPartnerOptions().catch(() => {});
  const tasks = [loadSummary().catch((e) => reportAccountsLoadError("ملخص الحسابات", e)),
    loadCash().catch((e) => reportAccountsLoadError("السيولة والموجودات", e))];
  if (!expenseLogWrap.classList.contains("hidden")) tasks.push(loadExpenses());
  if (!partnerLogWrap.classList.contains("hidden") || !partnerSectionWrap.classList.contains("hidden"))
    tasks.push(loadPartnerWithdrawals());
  if (!expensesOnly && !cashLogWrap.classList.contains("hidden")) tasks.push(loadCashLog());
  if (!expensesOnly && !costLogWrap.classList.contains("hidden")) tasks.push(loadCosts());
  if (!expensesOnly && !salesLogWrap.classList.contains("hidden")) tasks.push(loadSales());
  if (!expensesOnly && !purchasesLogWrap.classList.contains("hidden")) tasks.push(loadPurchases());
  return Promise.allSettled(tasks);
}
// لو بيانات المستخدم المحفوظة في المتصفح قديمة (صلاحيات جديدة اتضافت بعد آخر تسجيل دخول)
// كانت الكروت بتتخفي أو تظهر «مخفي» من غير سبب واضح. بنحدّثها من السيرفر عند فتح الصفحة.
async function refreshStoredUserPermissions() {
  try {
    const data = await authFetch("/current-user");
    const fresh = data?.user;
    if (!fresh || typeof fresh !== "object") return;
    localStorage.setItem("user", JSON.stringify(fresh));
    // بنقارن مفاتيح الصلاحيات بس — أي حاجة تانية (وقت آخر ظهور مثلاً) بتتغير كل طلب
    // ولو قارنّا بيها هنفضل نعمل reload من غير نهاية.
    const permChanged = Object.keys(fresh).some(
      (key) => key.startsWith("perm_") && Number(fresh[key] || 0) !== Number(user[key] || 0),
    );
    // ونعمل التحديث مرة واحدة بس في الجلسة، حماية إضافية من أي تكرار.
    if (permChanged && !sessionStorage.getItem("accountsPermsReloaded")) {
      sessionStorage.setItem("accountsPermsReloaded", "1");
      location.reload();
    }
  } catch (_) {
    // مفيش داعي نوقف الصفحة لو التحديث فشل؛ الصلاحيات القديمة هتفضل شغالة.
  }
}
cancelExpenseEdit();
cancelPartnerEdit();
cash_date.value = new Date().toISOString().slice(0, 10);
partner_date.value = new Date().toISOString().slice(0, 10);
applyTotalsPermissionView();
applyAccountRoleView();
reloadAll();
refreshStoredUserPermissions();
