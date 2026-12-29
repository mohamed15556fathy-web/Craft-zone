(function(){
  if(window.__craftZoneIdleGuardLoaded) return;
  window.__craftZoneIdleGuardLoaded = true;
  const token = localStorage.getItem('token');
  if(!token) return;
  const apiHeaders = { Authorization:'Bearer '+token, 'Content-Type':'application/json' };
  let idleMs = 180000;
  let locationEnabled = true;
  // القفل (منع الدخول) بيتفعّل من الإعدادات بس — التتبع العادي مالوش دعوة بالقفل.
  let locationGateEnabled = false;
  let lastActivity = Date.now();
  let dirty = true;
  let loggedOut = false;
  function redirectLogin(){ if(loggedOut) return; loggedOut=true; localStorage.clear(); location.href='login.html'; }
  async function post(url, body){
    try{
      const r = await fetch(url,{method:'POST',headers:apiHeaders,body:JSON.stringify(body||{})});
      if(r.status===401) redirectLogin();
      return r.ok;
    }catch(_){ return false; }
  }
  function touch(){ lastActivity = Date.now(); dirty = true; }
  ['click','keydown','mousemove','scroll','touchstart','input'].forEach(ev=>document.addEventListener(ev,touch,{passive:true}));
  async function loadSettings(){
    try{
      const r = await fetch('/session-settings',{headers:{Authorization:'Bearer '+token}});
      if(r.status===401) return redirectLogin();
      if(r.ok){
        const d = await r.json().catch(()=>({}));
        const seconds = Math.max(60, Number(d.idle_timeout_seconds||180));
        idleMs = seconds*1000;
        locationEnabled = String(d.location_tracking_enabled||'1') !== '0';
        locationGateEnabled = String(d.location_gate_enabled||'0') === '1';
      }
    }catch(_){ }
  }
  async function ping(){
    if(Date.now()-lastActivity >= idleMs){
      await post('/logout',{reason:'idle_timeout'});
      return redirectLogin();
    }
    if(dirty){
      await post('/session-ping',{active_at:new Date().toISOString()});
      dirty = false;
    }
  }
  // قفل الموقع: مفيش استخدام للنظام غير لما الموقع يتحدد.
  let gateEl = null;
  function showLocationGate(message){
    if(gateEl) { if(message) gateEl.querySelector('.cz-gate-msg').textContent = message; return; }
    gateEl = document.createElement('div');
    gateEl.id = 'czLocationGate';
    gateEl.style.cssText = 'position:fixed;inset:0;z-index:99999;background:rgba(8,20,34,.96);display:flex;align-items:center;justify-content:center;padding:24px;direction:rtl;font-family:Cairo,system-ui,sans-serif';
    gateEl.innerHTML = '<div style="max-width:460px;background:#0f1d2f;border:1px solid rgba(213,154,56,.45);border-radius:16px;padding:26px;text-align:center;color:#e6eef7">'
      + '<div style="font-size:44px;line-height:1">📍</div>'
      + '<h2 style="margin:10px 0 6px;color:#f1b657;font-size:20px">لازم تسمح بتحديد الموقع</h2>'
      + '<p class="cz-gate-msg" style="margin:0 0 16px;font-size:14px;line-height:1.9;color:#c7d4e2">مش هتقدر تستخدم النظام غير لما تسمح للمتصفح بتحديد موقعك.</p>'
      + '<button id="czGateRetry" style="background:linear-gradient(135deg,#d59a38,#b8792b);color:#fff;border:none;border-radius:10px;padding:12px 22px;font-size:15px;font-weight:800;font-family:inherit;cursor:pointer">اسمح بالموقع وحاول تاني</button>'
      + '</div>';
    document.body.appendChild(gateEl);
    document.getElementById('czGateRetry').onclick = function(){
      if(!navigator.geolocation){ showLocationGate('المتصفح ده مش بيدعم تحديد الموقع. جرّب متصفح تاني أو من الموبايل.'); return; }
      showLocationGate('بنحاول نجيب موقعك…');
      sendLocationOnce(true);
    };
  }
  function hideLocationGate(){ if(gateEl){ gateEl.remove(); gateEl = null; } }
  function sendLocationOnce(force){
    if(!locationEnabled) return;
    if(!navigator.geolocation){ if(locationGateEnabled) showLocationGate('المتصفح ده مش بيدعم تحديد الموقع.'); return; }
    navigator.geolocation.getCurrentPosition(function(pos){
      post('/session-location',{
        latitude: pos.coords.latitude,
        longitude: pos.coords.longitude,
        accuracy: pos.coords.accuracy,
        at: new Date().toISOString()
      }).then(function(){ hideLocationGate(); }).catch(function(){});
    }, function(err){
      if(!locationGateEnabled) return;
      const msg = err && err.code === 1
        ? 'إنت رافض إذن الموقع. لازم تسمح به من إعدادات المتصفح (علامة القفل جنب العنوان) وبعدين دوس حاول تاني.'
        : 'مش قادرين نحدد موقعك دلوقتي. اتأكد إن النت شغال والـGPS مفتوح وجرّب تاني.';
      showLocationGate(msg);
    }, {enableHighAccuracy:true, timeout:20000, maximumAge:0});
  }
  // الموقع بيتحدث كل 5 دقايق طول ما الصفحة مفتوحة (مش مرة واحدة).
  loadSettings().then(()=>{ sendLocationOnce(); setInterval(function(){ sendLocationOnce(); }, 300000); ping(); });
  setInterval(ping, 30000);
})();

// إصلاح حركة + / - في صفحة الورق القديمة بدون تغيير باقي النظام.
(function installPaperQuickMoveRepair(){
  if(!document.getElementById('pBody') || typeof window.quickMovePaper !== 'function') return;
  window.quickMovePaper = async function quickMovePaperFixed(id, dir){
    const p = paperData.find(row => Number(row.id) === Number(id));
    if(!p) return;
    let kg = toNum(document.getElementById('k'+id)?.value || 0);
    let sheets = toNum(document.getElementById('s'+id)?.value || 0);
    if(kg <= 0 && sheets <= 0) return alert('اكتب كجم أو فرخ');
    if(kg <= 0 && sheets > 0) kg = toNum(sheetsToKg(sheets,p.length,p.width,p.grammage));
    if(sheets <= 0 && kg > 0) sheets = toNum(kgToSheets(kg,p.length,p.width,p.grammage));
    if(dir < 0){
      const sheetBalance = toNum(p.total_sheets);
      const kgBalance = toNum(p.total_kg);
      const enoughBySheets = sheets > 0 && sheetBalance > 0 && sheets <= sheetBalance + 0.0001;
      const enoughByKg = kg > 0 && kgBalance > 0 && kg <= kgBalance + 0.01;
      if(!enoughBySheets && !enoughByKg && ((sheets > 0 && sheets > sheetBalance + 0.0001) || (kg > 0 && kg > kgBalance + 0.01))){
        return alert('الكمية أكبر من الرصيد');
      }
    }
    try{
      const result = await authFetch('/add-paper',{
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body:JSON.stringify({
          movement_id:p.id,
          length:p.length,
          width:p.width,
          grammage:p.grammage,
          color:p.color,
          paper_type:normalizePaperType(p.paper_type),
          paper_name:p.paper_name || '',
          kg:dir * kg,
          sheets:dir * sheets,
          min_kg:p.min_kg,
          min_sheets:p.min_sheets,
          buy_price_kg:p.buy_price_kg
        })
      });
      if(result?.paper){
        const index = paperData.findIndex(row => Number(row.id) === Number(result.paper.id));
        if(index >= 0) paperData[index] = {...paperData[index], ...result.paper};
      }
      await load();
      const kEl = document.getElementById('k'+id);
      const sEl = document.getElementById('s'+id);
      if(kEl) kEl.value = '';
      if(sEl) sEl.value = '';
    }catch(e){ alert(e.message); }
  };
})();
