(() => {
  'use strict';
  const token=localStorage.getItem('token');if(!token){location.replace('login.html');return;}
  const $=id=>document.getElementById(id), root=$('wbRoot'), view=document.body.dataset.view;
  const opts=new Intl.NumberFormat('ar-EG',{maximumFractionDigits:4}), dateFmt=new Intl.DateTimeFormat('sv-SE',{timeZone:'Africa/Cairo',year:'numeric',month:'2-digit',day:'2-digit'});
  const today=dateFmt.format(new Date()), money=v=>v==null?'—':opts.format(v)+' ج', count=v=>v==null?'—':opts.format(v);
  const norm=s=>String(s||'').trim().normalize('NFKC').replace(/\s+/g,' ').toLowerCase();
  const cashLabel={capital_in:'تمويل الورشة',capital_out:'سحب تمويل الورشة',income_in:'تحصيل شغل',adjust_in:'تسوية بالزيادة',adjust_out:'تسوية بالنقص',advance:'سلفة',payout:'قبض',cost:'مصروف',production_in:'تحصيل إنتاج',material:'خامات',expense:'مصروف'};
  let cache=null,seq=0,orderSeq=0,loaded=false;
  function status(message,error=false){const e=$('wbStatus');e.hidden=!message;e.textContent=message||'';e.classList.toggle('wb-error',error);}
  function node(tag,text,cls){const el=document.createElement(tag);el.textContent=text??'';if(cls)el.className=cls;return el;}
  for(const a of $('wbNav').querySelectorAll('a'))if(location.pathname.endsWith(a.getAttribute('href')))a.setAttribute('aria-current','page');
  async function request(url,method='GET',data){
    const r=await fetch(url,{method,headers:{Authorization:'Bearer '+token,...(data!==undefined?{'Content-Type':'application/json'}:{})},...(data!==undefined?{body:JSON.stringify(data)}:{})});
    const d=await r.json().catch(()=>({}));
    if(r.status===401){localStorage.removeItem('token');localStorage.removeItem('user');location.replace('login.html');throw Error('سجّل دخول تاني');}
    if(!r.ok)throw Error(r.status===403?'الصلاحية دي مش متاحة لحسابك.':(d.error||'تعذر تحميل أو حفظ بيانات الورشة'));
    return d;
  }
  function table(host,heads,rows,empty){
    host.replaceChildren();if(!rows.length){host.append(node('p',empty,'wb-card-body wb-empty'));return;}
    const tbl=document.createElement('table'),th=document.createElement('thead'),tr=document.createElement('tr');tbl.dataset.cz='off';
    heads.forEach(h=>tr.append(node('th',h)));th.append(tr);tbl.append(th);
    const body=document.createElement('tbody');
    for(const row of rows){const tr=document.createElement('tr');row.forEach((v,i)=>{const td=node('td');td.dataset.label=heads[i];td.append(v instanceof Node?v:node('span',v??'—'));tr.append(td);});body.append(tr);}
    tbl.append(body);host.append(tbl);
  }
  function kpis(host,items){host.replaceChildren();for(const [label,val,cls] of items){const p=node('div','',`wb-kpi${cls?' '+cls:''}`);p.append(node('small',label),node('b',val));host.append(p);}}
  function btn(label,fn){const e=node('button',label);e.type='button';e.addEventListener('click',fn);return e;}
  function bindForm(e,fn){e.addEventListener('submit',async event=>{event.preventDefault();const b=e.querySelector('button[type=submit]');b.disabled=true;try{await fn();}catch(err){status(err.message,true);}finally{b.disabled=false;}});}
  function preserveSelect(s,rows,current=s.value){s.replaceChildren();for(const [value,label] of rows){const e=node('option',label);e.value=value;s.append(e);}if([...s.options].some(o=>o.value===String(current)))s.value=current;}
  function showFinanceLinks(show){for(const a of $('wbNav').querySelectorAll('a'))if(!a.href.endsWith('workshop_output.html'))a.hidden=!show;}
  const OUTPUT=`<section class="wb-card"><div class="wb-card-head"><h2>تسجيل إنتاج</h2><label class="wb-inline">عرض يوم <input id="wbOutputFilterDay" type="date"></label></div><div class="wb-card-body">
  <p>سجّل كل بند في سطر مستقل حتى لو نفس اليوم. تسجيل الكمية وقيمة التصنيع مش حركة قبض ولا مصروف في حسابات المصنع.</p>
  <form id="wbOutputForm" class="wb-form" hidden><input id="wbOutputId" type="hidden">
  <label>التاريخ<input id="wbOutputDay" type="date"></label>
  <label class="wb-item-label">بند الشغل (اسم حر أو اختار من القايمة)<input id="wbItem" maxlength="150" list="wbItems" placeholder="مثال: شنط"><datalist id="wbItems"></datalist></label>
  <label>المقاس (اختياري)<input id="wbSize" maxlength="60" placeholder="مثال: 20×30×10"></label>
  <label>الكمية *<input id="wbQty" type="number" min="1" max="100000000" step="1" required></label>
  <label>إجمالي تصنيع يدوي (اختياري لو فيه سعر سارٍ)<input id="wbValue" type="number" min="0" max="100000000" step="0.01" placeholder="حسب سعر البند"></label>
  <details class="wb-full wb-extras" id="wbOutputExtras"><summary>اختياري: تكلفة يدوية، ربط أوردر أو ملاحظة</summary><div class="wb-form wb-extra-fields"><label>تكلفة الوحدة اليدوية (اختياري)<input id="wbCost" type="number" min="0" max="100000000" step="0.000001" placeholder="حسب السعر أو متوسط الأجور"></label>
  <label class="wb-check"><input id="wbMean" type="checkbox"> استخدم متوسط الأجور بدل التكلفة اليدوية</label>
  <div id="wbOrderBox"><label>ابحث برقم الأوردر أو اسم العميل (اختياري)<input id="wbOrderSearch" type="search" maxlength="60" placeholder="سيبه فاضي لو مفيش أوردر"></label><label>الأوردر المرتبط<select id="wbOrder"><option value="">بدون أوردر</option></select></label></div>
  <label>ملاحظة (اختياري)<input id="wbMemo" maxlength="500"></label></div></details>
  <p id="wbPriceHint" class="wb-full" aria-live="polite"></p>
  <div class="wb-actions wb-full"><button class="wb-primary" id="wbSaveOutput" type="submit">سجّل الإنتاج</button><button id="wbCancelOutput" type="button" onclick="resetWorkshopOutputDraft()" hidden>إلغاء التعديل</button></div>
  </form></div></section><section class="wb-card"><div class="wb-card-head"><h2>إنتاج اليوم المختار</h2><span id="wbOutputCount" class="wb-muted"></span></div><div id="wbOutputRows" class="wb-table"></div></section>`;
  const RATES=`<section class="wb-card"><div class="wb-card-head"><h2>سعر جديد بتاريخ سريان</h2></div><div class="wb-card-body">
  <p>السعر الجديد ينطبق على الإنتاج اللي هيتسجل بتاريخ السريان أو بعده. السطور المحفوظة قبل التعديل بتحتفظ بسعرها.</p>
  <form id="wbRateForm" class="wb-form" hidden>
  <label>بند الشغل *<input id="wbRateItem" maxlength="150" list="wbRateItems" required><datalist id="wbRateItems"></datalist></label>
  <label>سعر تصنيع القطعة *<input id="wbRatePrice" type="number" min="0" max="100000000" step="0.000001" required></label>
  <label>تاريخ السريان<input id="wbRateDate" type="date"></label>
  <label>تكلفة الوحدة اليدوية (اختياري)<input id="wbRateCost" type="number" min="0" max="100000000" step="0.000001" placeholder="سيبها فاضية لمتوسط الأجور"></label>
  <label>ملاحظة (اختياري)<input id="wbRateMemo" maxlength="500"></label>
  <button type="submit" class="wb-primary">احفظ السعر</button></form></div></section>
  <section class="wb-card"><div class="wb-card-head"><h2>الأسعار المحفوظة وتواريخها</h2></div><div id="wbRateRows" class="wb-table"></div></section>`;
  const ACCOUNTS=`<section class="wb-card"><div class="wb-card-head"><h2>خزنة الورشة المستقلة</h2><label class="wb-inline">اختار يوم في الأسبوع <input id="wbWeekFilterDay" type="date"></label></div>
  <div class="wb-card-body"><p id="wbRange"></p><div id="wbCashCards" class="wb-kpis"></div><p>الداخل والخارج هنا نقدية الورشة فقط. قيمة التصنيع في التقرير مش قبض فعلي. الأجور المدفوعة بتشمل السلف والقبض الصافي حسب تاريخ الدفع، مرة واحدة.</p>
  <form id="wbCashForm" class="wb-form" hidden><label>نوع الحركة<select id="wbCashKind"><option value="income_in">تحصيل شغل</option><option value="capital_in">تمويل الورشة</option><option value="capital_out">سحب تمويل</option><option value="adjust_in">تسوية بالزيادة</option><option value="adjust_out">تسوية بالنقص</option></select></label>
  <label>المبلغ *<input id="wbCashAmount" type="number" min="0.01" max="100000000" step="0.01" required></label><label>التاريخ<input id="wbCashDay" type="date"></label>
  <label>ملاحظة (اختياري)<input id="wbCashMemo" maxlength="350"></label><button type="submit" class="wb-primary">سجّل حركة الخزنة</button></form></div></section>
  <section class="wb-card"><div class="wb-card-head"><h2>تقرير الأسبوع</h2></div><div class="wb-card-body"><div id="wbWeekCards" class="wb-kpis"></div>
  <p>المتوسط = كل اللي اتدفع للصنايعية ÷ كل القطع. أي تكلفة يدوية مسجلة للبند بتحل محل المتوسط للكميات دي في الربح التقديري.</p></div><div id="wbItemRows" class="wb-table"></div></section>
  <section class="wb-card"><div class="wb-card-head"><h2>مقارنة بالأسبوع اللي فات</h2></div><div id="wbCompareRows" class="wb-table"></div></section>
  <section class="wb-card" id="wbOrderProfitBox" hidden><div class="wb-card-head"><h2>الأوردرات المرتبطة (تقدير)</h2></div><div class="wb-card-body"><p>سعر الأوردر ناقص تكلفة شغل الورشة المرتبط في الأسبوع ده فقط. الرقم مش صافي ربح الأوردر بالكامل، ومفيش قيد على حسابات المصنع.</p></div><div id="wbOrderProfitRows" class="wb-table"></div></section>
  <section class="wb-card"><div class="wb-card-head"><h2>حركات خزنة الورشة في الأسبوع</h2><a class="wb-button" href="workshop_history.html">السجل الكامل</a></div><div id="wbCashRows" class="wb-table"></div></section>`;
  function resetOutput(){const day=$('wbOutputFilterDay').value||today;$('wbOutputForm').reset();$('wbOutputId').value='';$('wbCost').disabled=false;$('wbOutputExtras').open=false;$('wbOutputDay').value=day;$('wbOutputDay').dataset.initial=day;$('wbSaveOutput').textContent='سجّل الإنتاج';$('wbCancelOutput').hidden=true;outputHint();}
  window.resetWorkshopOutputDraft=resetOutput;
  function outputHint(){
    const entry=cache?.rows?.find(r=>String(r.id)===$('wbOutputId').value), date=$('wbOutputDay').value||today;
    const p=cache?.date===date?cache.price_options.find(r=>r.item_key===norm($('wbItem').value)):null;
    const q=Number($('wbQty').value)||0;
    const canPreserve=entry&&entry.entry_date===date&&entry.item_key===norm($('wbItem').value||'شغل ورشة');
    const value=$('wbValue').value!==''?Number($('wbValue').value):canPreserve?(entry.valuation_kind==='fixed'?entry.mfg_total:Number(entry.unit_price)*q):p?Number(p.unit_price)*q:null;
    $('wbPriceHint').textContent=value!==null&&q?'قيمة التصنيع: '+money(Math.round(value*100)/100)+(canPreserve?' (السعر المحفوظ للسطر)':''):(p?'السعر الساري: '+money(p.unit_price)+' للقطعة.':date!==cache?.date?'اختار نفس اليوم من فلتر العرض علشان تشوف السعر الساري، أو اكتب إجمالي يدوي.':'لو مفيش سعر سارٍ للبند، اكتب إجمالي التصنيع يدوي.');
  }
  async function getOrderOptions(current=''){
    if(!cache?.can_link_order)return;
    const s=++orderSeq,j=await request('/workshop-output-order-options?q='+encodeURIComponent($('wbOrderSearch').value));if(s!==orderSeq)return;
    const select=$('wbOrder'), keep=String(current||select.value||'');const options=[['','بدون أوردر'],...j.orders.map(x=>[x.id,x.label+(x.customer?' · '+x.customer:'')])];
    if(keep&&!options.some(x=>String(x[0])===keep)){const found=cache.rows.find(r=>String(r.order_id)===keep);if(found)options.push([keep,found.order_label||keep]);}
    preserveSelect(select,options,keep);
  }
  function editOutput(r){
    $('wbOutputId').value=r.id;$('wbOutputDay').value=r.entry_date;$('wbItem').value=r.item_name;$('wbSize').value=r.size||'';$('wbQty').value=r.qty;
    $('wbValue').value='';$('wbCost').value=r.unit_cost??'';$('wbCost').disabled=false;$('wbMean').checked=false;$('wbMemo').value=r.memo||'';
    if(r.order_id&&![...$('wbOrder').options].some(o=>Number(o.value)===r.order_id)){const o=node('option',r.order_label||r.order_id);o.value=r.order_id;$('wbOrder').append(o);}
    $('wbOrder').value=r.order_id??'';$('wbOutputExtras').open=!!(r.order_id||r.memo||r.unit_cost!=null);$('wbSaveOutput').textContent='حفظ التعديل';$('wbCancelOutput').hidden=false;outputHint();$('wbOutputForm').scrollIntoView({block:'nearest'});
  }
  function drawOutput(d){
    $('wbOutputForm').hidden=!d.can_manage;$('wbOrderBox').hidden=!d.can_link_order;showFinanceLinks(d.finance_visible);
    const input=$('wbItems');input.replaceChildren();for(const x of d.price_options){const el=node('option');el.value=x.item_name;input.append(el);}
    $('wbOutputCount').textContent=count(d.rows.reduce((total,r)=>total+r.qty,0))+' قطعة';
    const rows=d.rows.map(r=>{
      const base=[r.item_name,r.size||'—',count(r.qty)];
      if(d.finance_visible)base.push(money(r.mfg_total),r.unit_cost==null?'متوسط الأجور':money(r.unit_cost));
      if(d.can_link_order)base.push(r.order_label||'بدون أوردر');base.push(r.memo||'—');
      if(d.can_delete){const wrap=node('div','','wb-actions');wrap.append(btn('تعديل',()=>editOutput(r)),btn('حذف',async()=>{if(!confirm('تحذف سطر الإنتاج ده؟ هيفضل ظاهر كإلغاء في السجل.'))return;try{await request('/delete-workshop-daily-output/'+r.id,'DELETE');if(String(r.id)===$('wbOutputId').value)resetOutput();await load();status('سطر الإنتاج اتحذف والإلغاء اتسجّل.');}catch(e){status(e.message,true);}}));base.push(wrap);}
      return base;
    });
    const labels=['البند','المقاس','الكمية',...(d.finance_visible?['إجمالي التصنيع','تكلفة الوحدة']:[]),...(d.can_link_order?['الأوردر']:[]),'الملاحظة',...(d.can_delete?['التحكم']:[])];
    table($('wbOutputRows'),labels,rows,'مفيش إنتاج مسجل لليوم ده.');outputHint();
    if(d.can_link_order&&$('wbOrder').options.length===1)getOrderOptions().catch(()=>{});
  }
  function drawRates(d){
    $('wbRateForm').hidden=!d.can_manage;const input=$('wbRateItems');input.replaceChildren();
    for(const item of [...new Set(d.rows.map(x=>x.item_name))]){const e=node('option');e.value=item;input.append(e);}
    table($('wbRateRows'),['البند','السريان','سعر التصنيع للوحدة','تكلفة الوحدة','الملاحظة','أضافه'],d.rows.map(r=>[r.item_name,r.effective_date,money(r.unit_price),r.unit_cost===null?'متوسط الأجور':money(r.unit_cost),r.memo||'—',r.created_by||'—']),'مفيش أسعار مسجّلة.');
  }
  function drawAccounts(d){
    const w=d.week,p=d.previous,c=d.cash;$('wbCashForm').hidden=!d.can_cash;
    $('wbRange').textContent='الأسبوع من '+w.w.from+' لحد '+w.w.to+'. الرصيد الحالي شامل كل الحركات حتى دلوقتي، وباقي الأرقام للأسبوع المختار.';
    kpis($('wbCashCards'),[['الرصيد الحالي',money(c.balance)],['صافي حركة الأسبوع',money(c.period_balance)],['دخل شغل متحصل',money(c.income)],['إجمالي داخل الخزنة',money(c.inflows)],['إجمالي خارج الخزنة',money(c.outflows)],['مصروفات الورشة',money(c.costs)],['إجمالي المدفوع للصنايعية',money(c.paid_workers)],['منها سلف',money(w.advances)],['منها قبض',money(w.payouts)]]);
    kpis($('wbWeekCards'),[['إجمالي القطع',count(w.qty)],['متوسط تكلفة القطعة',money(w.avg_unit_cost)],['قيمة التصنيع',money(w.manufacturing_value)],['المكسب التقديري',money(w.profit),w.profit!==null?(w.profit>=0?'profit':'loss'):'']]);
    table($('wbItemRows'),['البند','الكمية','تكلفة الوحدة','إجمالي التكلفة','قيمة التصنيع','المكسب','أساس التكلفة'],w.items.map(r=>[r.name,count(r.qty),money(r.unit_cost),money(r.cost),money(r.value),money(r.profit),r.manual_qty===0?'متوسط الأجور':r.manual_qty===r.qty?'يدوي':'متوسط + يدوي']),'مفيش قطع مسجلة للأسبوع ده.');
    const comp=[['الكمية','qty',count],['اللي اتدفع للصنايعية','wages',money],['متوسط تكلفة القطعة','avg_unit_cost',money],['إجمالي سعر التصنيع','manufacturing_value',money],['المكسب التقديري','profit',money]];
    table($('wbCompareRows'),['البند',w.w.from+' إلى '+w.w.to,p.w.from+' إلى '+p.w.to,'الفرق'],comp.map(([label,key,fmt])=>[label,fmt(w[key]),fmt(p[key]),w[key]==null||p[key]==null?'—':fmt(Math.round((w[key]-p[key])*10000)/10000)]),'');
    $('wbOrderProfitBox').hidden=!w.orders.length;
    table($('wbOrderProfitRows'),['الأوردر','الكمية المرتبطة','سعر الأوردر','تكلفة الورشة','السعر بعد تكلفة الورشة'],w.orders.map(o=>[o.label,count(o.qty),money(o.order_value),money(o.workshop_cost),money(o.profit)]),'مفيش أوردرات مرتبطة.');
    table($('wbCashRows'),['التاريخ','الحركة','المبلغ','الملاحظة','المستخدم'],c.ledger.map(r=>[r.entry_date,cashLabel[r.entry_kind]||r.entry_kind,money(r.delta),r.note||'—',r.created_by||'—']),'مفيش حركات خزنة مسجلة للأسبوع ده.');
  }
  async function load(quiet=false){
    const x=++seq;if(!quiet)status('جاري تحميل بيانات الورشة…');
    try{
      const q=view==='output'?'/workshop-daily-output?date='+encodeURIComponent($('wbOutputFilterDay').value):view==='rates'?'/workshop-output-prices':'/workshop-books?day='+encodeURIComponent($('wbWeekFilterDay').value);
      const d=await request(q);if(x!==seq)return;if(window.czLiveCanRender&&!window.czLiveCanRender())return;
      cache=d;loaded=true;if(view==='output')drawOutput(d);else if(view==='rates')drawRates(d);else drawAccounts(d);status('');
    }catch(e){if(x===seq&&!quiet)status(e.message,true);}
  }
  window.loadWorkshopBooks=()=>loaded?load(true):null;
  if(view==='output'){
    root.innerHTML=OUTPUT;$('wbOutputFilterDay').value=today;resetOutput();
    $('wbOutputFilterDay').addEventListener('change',()=>{if(!$('wbOutputId').value)$('wbOutputDay').value=$('wbOutputFilterDay').value;load();});
    for(const id of ['wbItem','wbQty','wbValue','wbOutputDay'])$(id).addEventListener('input',outputHint);
    let orderTimer; $('wbOrderSearch').addEventListener('input',()=>{clearTimeout(orderTimer);orderTimer=setTimeout(()=>getOrderOptions().catch(e=>status(e.message,true)),300);});
    $('wbMean').addEventListener('change',()=>{$('wbCost').disabled=$('wbMean').checked;});
    bindForm($('wbOutputForm'),async()=>{
      const v={id:$('wbOutputId').value||undefined, entry_date:$('wbOutputDay').value||today,item_name:$('wbItem').value,size:$('wbSize').value,qty:$('wbQty').value,memo:$('wbMemo').value};
      if($('wbValue').value!=='')v.manufacturing_amount=$('wbValue').value;
      if($('wbMean').checked)v.unit_cost=null;else if($('wbCost').value!=='')v.unit_cost=$('wbCost').value;
      if(cache.can_link_order)v.order_id=$('wbOrder').value||null;
      await request('/save-workshop-daily-output','POST',v);$('wbOutputFilterDay').value=v.entry_date;resetOutput();$('wbCost').disabled=false;await load();status('الإنتاج اتسجل في اليوم المختار.');
    });
  }else if(view==='rates'){
    root.innerHTML=RATES;$('wbRateDate').value=today;
    bindForm($('wbRateForm'),async()=>{
      await request('/save-workshop-output-price','POST',{item_name:$('wbRateItem').value,unit_price:$('wbRatePrice').value,
        effective_date:$('wbRateDate').value||today,unit_cost:$('wbRateCost').value,memo:$('wbRateMemo').value});
      $('wbRateForm').reset();$('wbRateDate').value=today;await load();status('السعر الجديد اتحفظ من تاريخ السريان.');
    });
  }else{
    root.innerHTML=ACCOUNTS;$('wbWeekFilterDay').value=today;$('wbCashDay').value=today;$('wbWeekFilterDay').addEventListener('change',()=>load());
    bindForm($('wbCashForm'),async()=>{await request('/save-workshop-cash-entry','POST',{entry_kind:$('wbCashKind').value,amount:$('wbCashAmount').value,entry_date:$('wbCashDay').value||today,note:$('wbCashMemo').value});$('wbCashAmount').value='';$('wbCashMemo').value='';await load();status('الحركة اتسجلت في خزنة الورشة فقط.');});
  }
  load();
})();
