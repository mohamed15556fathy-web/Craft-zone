(() => {
  'use strict';
  const $=id=>document.getElementById(id), token=localStorage.getItem('token');
  if(!token){location.replace('login.html');return;}
  const getURL=(base,params)=>base+(params.toString()?'?'+params.toString():'');
  const form=$('waFilters'), tbody=$('waRows'), status=$('waStatus');
  const keys={waFilterWorker:'worker',waFilterKind:'kind',waFilterActor:'actor',waFilterFrom:'from',waFilterTo:'to',waFilterSearch:'q'};
  let page=1, pages=1, sequence=0, applied=new URLSearchParams(), hasLoaded=false;
  const rs=new Intl.NumberFormat('ar-EG',{maximumFractionDigits:2}), dt=new Intl.DateTimeFormat('ar-EG',{timeZone:'Africa/Cairo',dateStyle:'short',timeStyle:'medium'});
  const withMeta=()=>{const p=new URLSearchParams(applied);p.set('meta','1');p.set('page',String(page));return p;};
  function fieldParams(){const p=new URLSearchParams();for(const [id,key] of Object.entries(keys)){const v=$(id).value.trim();if(v)p.set(key,v);}return p;}
  const num=v=>v==null?'':rs.format(v);
  function notify(message,error=false){status.hidden=!message;status.textContent=message||'';status.classList.toggle('wa-error',error);}
  async function authorized(url){
    const r=await fetch(url,{headers:{Authorization:'Bearer '+token},cache:'no-store'});
    if(r.status===401){localStorage.removeItem('token');localStorage.removeItem('user');location.replace('login.html');throw new Error('سجّل دخول تاني');}
    if(r.status===403)throw new Error('سجل الورشة متاح للي عنده صلاحية إجماليات الورشة أو إدارتها.');
    if(!r.ok){const j=await r.json().catch(()=>null);throw new Error(j?.error||'تعذر تحميل سجل الورشة');}return r;
  }
  function option(sel,value,label){const el=document.createElement('option');el.value=value;el.textContent=label;sel.append(el);}
  function applyOptions(f){
    if(!f)return;
    const defs=[["waFilterWorker",[["","كل الصنايعية"],["none","حركة من غير صنايعي"],...f.workers.map(x=>[x.id,x.name])]],
      ["waFilterKind",[["","كل الحركات"],...Object.entries(f.kinds)]],
      ["waFilterActor",[["","كل المستخدمين"],...f.actors.map(x=>[x.id,x.username&&x.username!==x.name?x.name+' ('+x.username+')':x.name])]]];
    for(const [id,rows] of defs){const sel=$(id),wanted=sel.value;sel.replaceChildren();for(const [v,l] of rows)option(sel,v,l);if([...sel.options].some(o=>o.value===wanted))sel.value=wanted;}
  }
  function s(text,css){const x=document.createElement('span');x.textContent=text;if(css)x.className=css;return x;}
  function stack(primary,secondary){const o=document.createElement('div');o.append(s(primary||'—'));if(secondary)o.append(s(secondary,'wa-meta'));return o;}
  function put(tr,label,node){const td=document.createElement('td');td.dataset.label=label;td.append(node);tr.append(td);}
  function snapshots(row){const box=document.createElement('div');box.className='wa-snap';for(const [title,val] of [['قبل',row.before],[row.imported?'البيانات':'بعد',row.after]])if(val){const b=document.createElement('b');b.textContent=title;box.append(b,s(val));}return box.childElementCount?box:s('—');}
  function draw(rows){
    const fragment=document.createDocumentFragment();
    for(const r of rows){const tr=document.createElement('tr');const date=r.occurred_at?dt.format(new Date(r.occurred_at)):'وقت التسجيل غير مسجل';
      put(tr,'وقت التسجيل',stack(date,r.effective_date?'تاريخ الحركة: '+r.effective_date:''));put(tr,'الصنايعي',s(r.worker_name||'—'));
      put(tr,'الحركة',stack(r.kind_label,r.imported?'بيانات قديمة':'') );
      let details=[];if(r.amount!==null)details.push(num(r.amount)+' ج');if(Number(r.hours)>0)details.push(num(r.hours)+' ساعة');
      put(tr,'المبلغ / الساعات',s(details.join(' / ')||'—',r.kind==='cash_in'?'wa-plus':r.kind==='cash_out'?'wa-minus':''));
      put(tr,'السبب',s(r.reason?(r.kind.endsWith('_remove')?'السبب الأصلي: ':'')+r.reason:'—'));put(tr,'المستخدم / المصدر',stack(r.actor||'غير مسجل',[r.origin,r.device].filter(Boolean).join(' · ')||'المصدر غير مسجل'));
      put(tr,'قبل / بعد',snapshots(r));fragment.append(tr);
    }
    tbody.replaceChildren(fragment);
  }
  async function load(quiet=false){
    const seq=++sequence;if(!quiet)notify('جاري تحميل سجل الورشة…');
    try{
      const r=await authorized(getURL('/workshop-activity',withMeta())),j=await r.json();if(seq!==sequence)return;
      if(window.czLiveCanRender&&!window.czLiveCanRender())return;
      applyOptions(j.filters);draw(j.rows);hasLoaded=true;page=j.page;pages=j.pages;
      const any=j.rows.length>0;form.hidden=false;$('waNote').hidden=false;$('waTableWrap').hidden=!any;
      $('waCount').textContent=num(j.total)+' حركة';$('waPager').hidden=pages<=1;$('waPage').textContent=num(page)+' من '+num(pages);
      $('waPrev').disabled=page<=1;$('waNext').disabled=page>=pages;notify(any?'':'مفيش حركات مطابقة للفلاتر دي.');
    }catch(e){if(seq===sequence&&!quiet)notify(e.message,true);}
  }
  form.addEventListener('submit',e=>{e.preventDefault();page=1;applied=fieldParams();load();});
  form.addEventListener('reset',()=>{setTimeout(()=>{page=1;applied=fieldParams();load();},0);});
  $('waPrev').addEventListener('click',()=>{if(page>1){page--;load();}});$('waNext').addEventListener('click',()=>{if(page<pages){page++;load();}});
  $('waCsv').addEventListener('click',async()=>{const button=$('waCsv');button.disabled=true;try{
    const r=await authorized(getURL('/workshop-activity/export',fieldParams())),url=URL.createObjectURL(await r.blob());
    const a=document.createElement('a');a.href=url;a.download='workshop-activity.csv';document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),5000);
  }catch(e){notify(e.message,true);}finally{button.disabled=false;}});
  window.loadWorkshopHistory=()=>hasLoaded?load(true):null;
  load();
})();
