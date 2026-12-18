/* Refresh only changed, visible factory data; never navigate or clear a draft. */
(() => {
  'use strict';
  const page = location.pathname.split('/').pop() || 'index.html';
  const route = {
    'index.html': [['orders','stock','money','settings'], () => loadDashboard()],
    'orders_list.html': [['orders','customers','stock','settings'], () => load()],
    'add_order.html': [['customers','stock','settings','traders'], () => Promise.all([loadCustomersList(true),loadOrderStageOptions(),loadTraderOrderOptions(),loadPaymentActorOptions()])],
    'calculator.html': [['stock','settings'], () => refreshCalculatorStock()],
    'cutting_optimizer.html': [['stock','settings'], () => refreshCuttingOptimizerLists()],
    'accounts.html': [['money','orders','stock','settings'], () => reloadAll()],
    'workshop_history.html': [['workshop','activity'], () => window.loadWorkshopHistory()],
    'workshop_output.html': [['workshop','orders'], () => window.loadWorkshopBooks()],
    'workshop_accounts.html': [['workshop','orders','settings'], () => window.loadWorkshopBooks()],
    'workshop_rates.html': [['workshop'], () => window.loadWorkshopBooks()],
    'workshop.html': [['workshop','orders','settings'], () => Promise.all([loadAll(), typeof ORDERS !== 'undefined' && document.querySelector('.wk-tab.active[data-tab="production"]') ? loadOrders() : null])],
    'inventory.html': [['stock','orders','settings'], () => load()],
    'bags.html': [['stock','orders','settings'], () => loadAll()],
    'handles.html': [['stock','settings'], () => Promise.all([loadHandles(), document.getElementById('historyWrap')?.classList.contains('hidden') ? null : loadHistory()])],
    'history.html': [['stock','orders'], () => loadH()],
    'bags_history.html': [['stock','orders'], () => loadH()],
    'paper_consumed.html': [['stock','orders'], () => load()],
    'reports.html': [['money','orders','stock','settings'], () => load()],
    'customers.html': [['orders','customers','settings'], () => loadCustomers()],
    'purchases.html': [['money','stock','settings'], () => reloadAll()],
    'debts.html': [['money','orders','settings'], () => reloadAll()],
    'partners.html': [['money','orders','settings','traders'], () => loadAll()],
    'forms.html': [['stock','settings'], () => loadForms()],
    'artisans.html': [['orders','stock','money','settings'], () => reloadAll()],
    'settings.html': [['settings'], () => loadAll()],
    'users.html': [['settings'], () => loadUsers()],
    'activity_logs.html': [['activity'], () => reloadAll()],
    'traders.html': [['traders','orders','money','settings'], () => window.czReloadLiveData()],
    'trader_accounts.html': [['traders','orders','settings'], () => window.czReloadLiveData()]
  }[page];
  if (!route || !localStorage.getItem('token')) return;
  const nativeFetch = window.fetch.bind(window);
  const keys = ['all', ...route[0]];
  const dataPollDelay = () => 20000 + Math.random() * 5000;
  const ignoredWrite = /^\/(?:login|logout|set-theme|session(?:-[^/?]+)?|auth(?:\/[^/?]+)?|backup-db(?:-file)?|system-backup-now|system-health-repair-dry-run)(?:$|[/?])/;
  let timer, seen, disabled = false, hinted = false, busy = false, again = false, parked = false, failures = 0, applying = false, failedRead = false;
  let channel;
  try { channel = new BroadcastChannel('cz-factory-data-v1'); } catch (_) {}
  const changed = new Map();
  const original = new WeakMap();
  let action = null;
  const editField = 'input:not([type=hidden]):not([type=button]):not([type=submit]):not([readonly]), select:not([disabled]), textarea:not([readonly]), [contenteditable=true]';
  const readControl = /^(?:wboutputfilter|wbweekfilter|wafilter|filter|search|sort|q$|showempty|attdate$|sfrom$|sto$|fromdate$|todate$|datefrom$|dateto$|reportfrom$|reportto$|pageno$)/i;
  const container = e => e?.closest('form, .form-grid, .modal, dialog, details, tr, .form-row, .panel');
  const value = e => e.matches('input[type=checkbox],input[type=radio]') ? e.checked : String(e.value ?? e.textContent ?? '');
  const isVisible = e => !!e?.isConnected && e.getClientRects().length > 0 && getComputedStyle(e).visibility !== 'hidden' && getComputedStyle(e).opacity !== '0';
  function field(e) { return e?.matches?.(editField) && !readControl.test(e.id || e.name || ''); }
  function canApply() {
    for (const [e, baseline] of changed) if (!isVisible(e) || value(e) === baseline) changed.delete(e);
    if (changed.size || (field(document.activeElement) && isVisible(document.activeElement))) return false;
    const overlay = 'dialog[open], .modal, [role=dialog], .modal-overlay, .att-editing, #workerEditor[open], #editModal[open]';
    return ![...document.querySelectorAll(overlay)].some(isVisible);
  }
  document.addEventListener('focusin', e => { if (field(e.target) && !changed.has(e.target)) original.set(e.target, value(e.target)); }, true);
  function noteEdit(e) {
    const el = e.target;
    if (field(el) && !changed.has(el)) changed.set(el, original.has(el) ? original.get(el) : Symbol('edited'));
  }
  document.addEventListener('input', noteEdit, true);
  document.addEventListener('change', noteEdit, true);
  function noteAction(e) {
    const el = e.target.closest?.('button, input[type=submit], form, [role=button]');
    if (!el) return;
    const form = container(el);
    action = { form, time: Date.now() };
    if (/^\s*(?:reset|cancel|close)/i.test(el.getAttribute('onclick') || '') || el.type === 'reset') {
      setTimeout(() => clearDraft(form), 0);
    }
  }
  document.addEventListener('click', noteAction, true);
  document.addEventListener('submit', noteAction, true);
  document.addEventListener('focusout', () => { if (parked) schedule(500); }, true);
  function clearDraft(form) {
    if (!form) return;
    for (const el of changed.keys()) if (!el.isConnected || form.contains(el)) { changed.delete(el); original.delete(el); }
    if (parked) schedule(600);
  }
  function schedule(ms = dataPollDelay()) {
    clearTimeout(timer);
    if (!document.hidden && !disabled) timer = setTimeout(check, ms);
  }
  function different(a,b) {
    return a.instance !== b.instance || keys.some(k => a.topics[k] !== b.topics[k]);
  }
  async function check() {
    if (document.hidden || disabled) return;
    if (busy) { again=true; return; }
    const token = localStorage.getItem('token');
    if (!token) return;
    busy=true;
    try {
      const r = await nativeFetch('/data-revision', { headers: { Authorization: 'Bearer ' + token }, cache: 'no-store' });
      if (r.status === 401 || r.status === 403 || r.status === 404) { disabled=true; return; }
      if (!r.ok) throw new Error('revision unavailable');
      const next = await r.json();
      if (!next?.instance || !next.topics) throw new Error('revision unavailable');
      failures=0;
      if (!seen && !hinted) { seen=next; return; }
      if (seen && !different(seen,next)) { parked=false; return; }
      if (document.hidden || !canApply()) { parked=true; return; }
      applying=true; failedRead=false;
      try { await route[1](); } finally { applying=false; }
      if (failedRead) throw new Error('refresh deferred');
      seen=next; parked=false; hinted=false;
    } catch (_) { failures++; }
    finally {
      busy=false;
      if (!document.hidden) { schedule(again ? 1000 : failures ? Math.min(90000, 25000 * failures) : dataPollDelay()); again=false; }
    }
  }
  // Some data loaders replace their table nodes. Recheck if an edit started while their HTTP request was in flight.
  window.czLiveCanRender = () => {
    if (!applying || (!document.hidden && canApply())) return true;
    failedRead=true; parked=true; return false;
  };
  window.fetch = function(input, options) {
    const method = String(options?.method || input?.method || 'GET').toUpperCase();
    let url;
    try { url=new URL(input?.url || input, location.origin); } catch (_) { return nativeFetch(input,options); }
    const sameOrigin=url.origin===location.origin;
    if (sameOrigin && applying && method==='GET') {
      const headers=new Headers(options?.headers || input?.headers); headers.set('X-CZ-Passive-Refresh','1');
      return nativeFetch(input, {...options,headers}).then(r=>{ if (!r.ok) failedRead=true; return r; },e=>{ failedRead=true; throw e; });
    }
    const writing=sameOrigin && ['POST','PUT','PATCH','DELETE'].includes(method) && !ignoredWrite.test(url.pathname);
    const form=writing && action && Date.now()-action.time<1200 ? action.form : null;
    const result=nativeFetch(input,options);
    if (writing) result.then(r=>{
      if (!r.ok) return;
      clearDraft(form);
      hinted=true; schedule(800);
      if (channel) channel.postMessage('changed');
    },()=>{});
    return result;
  };
  if (channel) channel.onmessage=e=>{ if (e.data==='changed') { hinted=true; schedule(700); } };
  document.addEventListener('visibilitychange',()=>{ if (document.hidden) clearTimeout(timer); else schedule(150); });
  window.addEventListener('online',()=>schedule(500));
  schedule(150);
})();
