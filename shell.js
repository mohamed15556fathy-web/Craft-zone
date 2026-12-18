/* Craft Zone — shell: sidebar + topbar for the new design.
   Desktop only (>=1024px). Phones keep the existing mobile.js shell. */
(function () {
  'use strict';
  if (window.__CZ_SHELL__) return;
  window.__CZ_SHELL__ = 1;

  var ICONS = {
    sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2.5v2M12 19.5v2M2.5 12h2M19.5 12h2M5 5l1.4 1.4M17.6 17.6 19 19M19 5l-1.4 1.4M6.4 17.6 5 19"/>',
    moon: '<path d="M20 13.5A8 8 0 0 1 10.5 4a7 7 0 1 0 9.5 9.5Z"/>',
    home: '<path d="M4 10.5 12 4l8 6.5V20a1 1 0 0 1-1 1h-4v-6H9v6H5a1 1 0 0 1-1-1z"/>',
    box: '<path d="M3.5 7.5 12 3l8.5 4.5v9L12 21 3.5 16.5z"/><path d="M3.5 7.5 12 12l8.5-4.5M12 12v9"/>',
    calc: '<path d="M6 3.5h12a1.5 1.5 0 0 1 1.5 1.5v14a1.5 1.5 0 0 1-1.5 1.5H6A1.5 1.5 0 0 1 4.5 19V5A1.5 1.5 0 0 1 6 3.5Z"/><path d="M7.5 7h9v3h-9z"/><circle cx="8.5" cy="14" r="1"/><circle cx="12" cy="14" r="1"/><circle cx="15.5" cy="14" r="1"/>',
    ruler: '<path d="M3 15 15 3l6 6L9 21z"/><path d="M7 11l2 2M10 8l2 2M13 5l2 2"/>',
    users: '<circle cx="9" cy="8" r="3"/><path d="M3.5 20a5.5 5.5 0 0 1 11 0"/><path d="M16 6.2a3 3 0 0 1 0 5.6M17.5 20a5.5 5.5 0 0 0-2.2-4.4"/>',
    cash: '<rect x="3" y="6" width="18" height="12" rx="2"/><circle cx="12" cy="12" r="2.5"/>',
    chart: '<path d="M4 20V4"/><path d="M4 20h16"/><rect x="7" y="12" width="3" height="5"/><rect x="12" y="8" width="3" height="9"/><rect x="17" y="5" width="3" height="12"/>',
    gear: '<circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.6 1.6 0 0 0 .3 1.8l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.6 1.6 0 0 0-1.8-.3 1.6 1.6 0 0 0-1 1.5V21a2 2 0 1 1-4 0v-.1a1.6 1.6 0 0 0-1-1.5 1.6 1.6 0 0 0-1.8.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.6 1.6 0 0 0 .3-1.8 1.6 1.6 0 0 0-1.5-1H3a2 2 0 1 1 0-4h.1a1.6 1.6 0 0 0 1.5-1 1.6 1.6 0 0 0-.3-1.8l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.6 1.6 0 0 0 1.8.3H9a1.6 1.6 0 0 0 1-1.5V3a2 2 0 1 1 4 0v.1a1.6 1.6 0 0 0 1 1.5 1.6 1.6 0 0 0 1.8-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.6 1.6 0 0 0-.3 1.8V9a1.6 1.6 0 0 0 1.5 1H21a2 2 0 1 1 0 4h-.1a1.6 1.6 0 0 0-1.5 1z"/>',
    shield: '<path d="M12 3l7 3v6c0 4.4-3 7.6-7 9-4-1.4-7-4.6-7-9V6z"/><path d="M9 12l2 2 4-4"/>',
    lock: '<rect x="4.5" y="10.5" width="15" height="10" rx="2"/><path d="M8 10.5V7a4 4 0 0 1 8 0v3.5"/>',
    menu: '<path d="M4 7h16M4 12h16M4 17h16"/>',
    cart: '<path d="M3 4h2.2l2.3 10.2a2 2 0 0 0 2 1.6h7.6a2 2 0 0 0 2-1.5L21 8H6"/><circle cx="10" cy="19.5" r="1.6"/><circle cx="17.5" cy="19.5" r="1.6"/>',
    truck: '<path d="M2.5 6.5h10v10h-10z"/><path d="M12.5 9.5h4l3 3v4h-7z"/><circle cx="6.5" cy="18" r="1.7"/><circle cx="16.5" cy="18" r="1.7"/>',
    scissors: '<circle cx="6" cy="6" r="2.2"/><circle cx="6" cy="18" r="2.2"/><path d="M8 7.5 20 18M8 16.5 20 6"/>',
    alert: '<path d="M12 4l9 16H3z"/><path d="M12 10v4M12 17.2v.1"/>',
    clock: '<circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 2"/>',
    search: '<circle cx="11" cy="11" r="6.5"/><path d="M16 16l4 4"/>',
    printer: '<path d="M7 8V3.5h10V8"/><rect x="4" y="8" width="16" height="8" rx="2"/><path d="M7 16h10v4.5H7z"/>',
    back: '<path d="M14 6l-6 6 6 6"/>',
    image: '<rect x="3.5" y="4.5" width="17" height="15" rx="2"/><circle cx="8.5" cy="9.5" r="1.5"/><path d="M4 17l5-5 4 4 3-3 4 4"/>',
    star: '<path d="M12 4l2.5 5.2 5.5.8-4 3.9 1 5.6-5-2.7-5 2.7 1-5.6-4-3.9 5.5-.8z"/>',
    pin: '<path d="M12 21s7-6.2 7-11a7 7 0 1 0-14 0c0 4.8 7 11 7 11z"/><circle cx="12" cy="10" r="2.5"/>'
  };
  function svg(name) {
    var d = ICONS[name] || ICONS.box;
    return '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round">' + d + '</svg>';
  }

  // [href, label, icon, permission, group, extraMatch]
  var NAV = [
    ['index.html', 'لوحة التحكم', 'home', '', 'التشغيل'],
    ['orders_list.html', 'الأوردرات', 'box', 'perm_view_orders', 'التشغيل'],
    ['calculator.html', 'الحاسبة', 'calc', 'perm_calculator', 'التشغيل'],
    ['inventory.html', 'المخزن', 'ruler', 'perm_view_inventory', 'التشغيل', ['bags.html', 'handles.html', 'bags_history.html', 'history.html', 'cutting_optimizer.html']],
    ['paper_consumed.html', 'الورق المستهلك', 'box', 'perm_view_inventory', 'التشغيل'],
    ['workshop.html', 'الورشة', 'users', 'perm_view_workshop', 'التشغيل', ['artisans.html']],
    ['workshop_output.html', 'إنتاج الورشة اليومي', 'box', ['perm_view_workshop','perm_manage_workshop'], 'التشغيل', [], true],
    ['workshop_accounts.html', 'حسابات الورشة', 'cash', ['perm_view_workshop_totals','perm_manage_workshop'], 'التشغيل', [], true],
    ['workshop_rates.html', 'تسعير شغل الورشة', 'calc', ['perm_view_workshop_totals','perm_manage_workshop'], 'التشغيل', [], true],
    ['workshop_history.html', 'سجل الورشة', 'clock', ['perm_view_workshop_totals','perm_manage_workshop'], 'التشغيل', [], true],
    ['accounts.html', 'الحسابات', 'cash', 'perm_view_accounts', 'المالية', ['debts.html', 'purchases.html', 'suppliers.html', 'traders.html']],
    ['partners.html', 'الشركاء', 'users', 'perm_view_partners', 'المالية'],
    ['reports.html', 'التقارير', 'chart', 'perm_view_reports', 'المالية', ['customers.html']],
    ['settings.html', 'الإعدادات', 'gear', 'perm_system_config', 'النظام', ['forms.html', 'activity_logs.html']],
    ['settings.html#health', 'فحص النظام', 'shield', 'perm_system_config', 'النظام'],
    ['users.html', 'المستخدمين', 'lock', 'perm_users', 'النظام']
  ];

  function currentUser() {
    try { return JSON.parse(localStorage.getItem('user') || 'null') || {}; } catch (e) { return {}; }
  }
  function can(u, perm) {
    if (!perm) return true;
    if (u.username === 'admin' || u.role === 'super_admin') return true;
    return Number(u[perm] || 0) === 1;
  }
  function here() {
    var p = location.pathname.split('/').pop() || 'index.html';
    return p + (location.hash || '');
  }
  function buildSide() {
    var u = currentUser();
    var html = '<div class="brand"><img src="assets/logo-dark.png" alt="Craft Zone"><div><span class="bsub">نظام المصنع</span></div></div>';
    var group = '';
    NAV.forEach(function (item) {
      var href = item[0], label = item[1], ic = item[2], perm = item[3], grp = item[4], extra = item[5] || [];
      if (Array.isArray(perm) ? !perm.some(function(p){ return can(u,p); }) : !can(u, perm)) return;
      if (grp !== group) { group = grp; html += '<div class="ng">' + grp + '</div>'; }
      var page = href.split('#')[0];
      var on = here() === href || (here().split('#')[0] === page && href.indexOf('#') < 0);
      html += '<a class="ni' + (on ? ' on' : '') + (item[6] ? ' ni-sub' : '') + '" href="' + href + '"><span data-ic="' + ic + '"></span> ' + label + '</a>';
    });
    html += '<div class="who"><div class="av">' + String(u.full_name || u.username || '?').trim().charAt(0) + '</div><div><b>' + (u.full_name || u.username || '') + '</b><span>' + (u.role || '') + '</span></div><a class="out" href="login.html" onclick="try{localStorage.clear()}catch(e){}" title="خروج"><span data-ic="back"></span></a></div>';
    return html;
  }

  /* ---------- theme (light / dark) ---------- */
  function readStoredTheme(){ try{ var t=localStorage.getItem('cz-theme'); return (t==='dark'||t==='light')?t:''; }catch(e){ return ''; } }
  function readUserTheme(){ try{ var u=JSON.parse(localStorage.getItem('user')||'{}'); return (u.theme==='dark'||u.theme==='light')?u.theme:''; }catch(e){ return ''; } }
  function currentTheme(){ return document.documentElement.getAttribute('data-theme')==='dark' ? 'dark' : 'light'; }
  function paintToggle(){
    var btn=document.querySelector('[data-theme-toggle]');
    if(!btn) return;
    var dark=currentTheme()==='dark';
    btn.setAttribute('aria-pressed', dark?'true':'false');
    btn.setAttribute('title', dark?'الوضع النهاري':'الوضع الليلي');
    var span=btn.querySelector('[data-ic]');
    if(span){ span.setAttribute('data-ic', dark?'sun':'moon'); span.removeAttribute('data-done'); span.innerHTML=svg(dark?'sun':'moon'); span.setAttribute('data-done','1'); }
  }
  function applyTheme(theme){
    var dark = theme==='dark';
    document.documentElement.setAttribute('data-theme', dark?'dark':'light');
    try{ localStorage.setItem('cz-theme', dark?'dark':'light'); }catch(e){}
    paintToggle();
  }
  function saveTheme(theme){
    var user=null;
    try{ user=JSON.parse(localStorage.getItem('user')||'null'); }catch(e){}
    if(user && user.id){
      user.theme=theme;
      try{ localStorage.setItem('user', JSON.stringify(user)); }catch(e){}
      try{
        fetch('/set-theme',{method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+localStorage.getItem('token')},body:JSON.stringify({theme:theme})});
      }catch(e){}
    }
  }
  function toggleTheme(){
    var next = currentTheme()==='dark' ? 'light' : 'dark';
    applyTheme(next);
    saveTheme(next);
  }

  // v10.17: على الشاشات الضيقة السايدبار بيتقفل ورا زرار القائمة.
  // الزرار بيتحط جوه التوب بار (أول عنصر، يعني على ناحية السايدبار)، والخلفية
  // المعتمة بتتقفل الدرج لما تتضغط.
  function drawerHost() { return document.querySelector('.app') || document.body; }
  function setSideOpen(open) {
    var host = drawerHost();
    host.classList.toggle('cz-side-open', !!open);
    if (host !== document.body) document.body.classList.toggle('cz-side-open', !!open);
    var btn = document.querySelector('.cz-burger');
    if (btn) btn.setAttribute('aria-expanded', open ? 'true' : 'false');
  }
  function toggleSide(force) {
    var host = drawerHost();
    var open = (force === undefined) ? !host.classList.contains('cz-side-open') : !!force;
    setSideOpen(open);
    return open;
  }
  function wireSideDrawer() {
    var top = document.querySelector('.topbar');
    if (top && !top.querySelector('.cz-burger')) {
      var b = document.createElement('button');
      b.type = 'button';
      b.className = 'cz-burger';
      b.setAttribute('aria-label', 'القائمة');
      b.setAttribute('aria-expanded', 'false');
      b.innerHTML = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M4 7h16M4 12h16M4 17h16"/></svg>';
      b.addEventListener('click', function () { toggleSide(); });
      top.insertBefore(b, top.firstChild);
    }
    var host = drawerHost();
    if (!host.querySelector('.cz-side-bd')) {
      var bd = document.createElement('div');
      bd.className = 'cz-side-bd';
      bd.addEventListener('click', function () { setSideOpen(false); });
      host.appendChild(bd);
    }
    var side = document.querySelector('.side');
    if (side && !side.getAttribute('data-drawer-wired')) {
      side.setAttribute('data-drawer-wired', '1');
      side.addEventListener('click', function (e) {
        var a = e.target && e.target.closest ? e.target.closest('a') : null;
        if (a) setSideOpen(false);
      });
    }
    if (!window.__czDrawerKeys) {
      window.__czDrawerKeys = true;
      document.addEventListener('keydown', function (e) { if (e.key === 'Escape') setSideOpen(false); });
      window.addEventListener('resize', function () { if (window.innerWidth > 1023) setSideOpen(false); });
    }
  }

  function fill() {
    // حساب التاجر مالوش دعوة بواجهة الإدارة: أي صفحة إدارية ترجّعه لصفحته.
    if (currentUser().role === 'trader' && !/trader\.html$/i.test(location.pathname)) { location.replace('trader.html'); return; }
    var side = document.querySelector('[data-shell="side"], .side');
    if (side && !side.getAttribute('data-filled')) {
      side.innerHTML = buildSide();
      side.setAttribute('data-filled', '1');
    }
    // icons for injected markup
    document.querySelectorAll('[data-ic]').forEach(function (el) {
      if (!el.getAttribute('data-done')) { el.innerHTML = svg(el.getAttribute('data-ic')); el.setAttribute('data-done', '1'); }
    });
    var top = document.querySelector('[data-shell="top"]');
    if (top && !top.getAttribute('data-filled')) {
      var u = currentUser();
      var d = new Date();
      var days = ['الأحد', 'الاتنين', 'التلاتاء', 'الأربعاء', 'الخميس', 'الجمعة', 'السبت'];
      var months = ['يناير', 'فبراير', 'مارس', 'أبريل', 'مايو', 'يونيو', 'يوليو', 'أغسطس', 'سبتمبر', 'أكتوبر', 'نوفمبر', 'ديسمبر'];
      var dateTxt = days[d.getDay()] + ' ' + d.getDate() + ' ' + months[d.getMonth()] + ' ' + d.getFullYear();
      top.innerHTML = '<div class="search"><span data-ic="search"></span><input placeholder="ابحث…" onkeydown="if(event.key===\'Enter\'){location.href=\'orders_list.html?q=\'+encodeURIComponent(this.value)}"></div>' +
        '<div class="spacer"></div>' +
        '<button class="iconbtn" type="button" data-theme-toggle onclick="czShell.toggleTheme()" title="الوضع الليلي"><span data-ic="moon"></span></button>' +
        '<span class="tchip"><span data-ic="clock"></span> ' + dateTxt + '</span>' +
        '<a class="iconbtn" href="index.html" title="الرئيسية"><span data-ic="home"></span></a>' +
        '<div class="who2"><div class="av">' + String(u.full_name || u.username || '?').trim().charAt(0) + '</div><div><b>' + (u.full_name || u.username || '') + '</b><span>' + (u.role || '') + '</span></div></div>';
      top.setAttribute('data-filled', '1');
      document.querySelectorAll('[data-ic]').forEach(function (el) {
        if (!el.getAttribute('data-done')) { el.innerHTML = svg(el.getAttribute('data-ic')); el.setAttribute('data-done', '1'); }
      });
    }
    paintToggle();
    wireSideDrawer();
    // standalone (legacy) pages: fixed sidebar, no .app wrapper
    if (!document.querySelector('.app') && side && side.parentNode === document.body) {
      document.body.classList.add('cz-has-side');
    }
  }
  if(!document.documentElement.getAttribute('data-theme')){
    var t0 = readStoredTheme() || readUserTheme();
    if(t0) document.documentElement.setAttribute('data-theme', t0);
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', fill);
  else fill();
  window.czShell = { fill: fill, svg: svg, applyTheme: applyTheme, toggleTheme: toggleTheme, currentTheme: currentTheme, toggleSide: toggleSide, setSideOpen: setSideOpen };
})();
