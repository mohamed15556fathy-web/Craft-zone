/* Craft Zone — theme boot: applies the saved theme before the first paint. */
(function(){try{
  // الثيم المحفوظ للمستخدم في السيستم هو الأساس لو المتصفح لسه مفيهوش اختيار محلي،
  // عشان كل الصفحات تفتح بنفس الثيم على أي جهاز.
  var t=localStorage.getItem('cz-theme');
  if(t!=='dark'&&t!=='light'){
    var u=JSON.parse(localStorage.getItem('user')||'{}');
    if(u && (u.theme==='dark'||u.theme==='light')) t=u.theme;
  }
  if(t==='dark'||t==='light'){document.documentElement.setAttribute('data-theme',t);}
}catch(e){}})();

/* ---------- one date format for the whole system: dd-mm-yyyy ---------- */
(function(){
  if (window.__czDateFmt) return; window.__czDateFmt = true;
  var pad = function(n){ return (n < 10 ? '0' : '') + n; };
  function parts(v){
    if (v === null || v === undefined || v === '') return null;
    var d = (v instanceof Date) ? v : new Date(v);
    if (isNaN(d.getTime())) return null;
    return d;
  }
  function dateOnly(v){ var d = parts(v); return d ? pad(d.getDate()) + '-' + pad(d.getMonth() + 1) + '-' + d.getFullYear() : (v === null || v === undefined ? '' : String(v)); }
  function dateTime(v){ var d = parts(v); return d ? dateOnly(d) + ' ' + pad(d.getHours()) + ':' + pad(d.getMinutes()) : dateOnly(v); }
  window.czDate = dateOnly;
  window.czDateTime = dateTime;
  Date.prototype.toLocaleDateString = function(){ return dateOnly(this); };
  Date.prototype.toLocaleString = function(){ return dateTime(this); };
  Date.prototype.toLocaleTimeString = function(){ return pad(this.getHours()) + ':' + pad(this.getMinutes()); };
})();
