/* One order/item view. Reuses the existing order routes and actions. */
(function(){
  'use strict';
  function getId(){return Number(new URLSearchParams(location.search).get('detail'))||0;}
  function price(n){return fmtMoney(Number(n)||0);}
  function round(n){return Math.round((n + Number.EPSILON)*100)/100;}
  function total(rows,key){return round(rows.reduce((sum,row)=>sum+(Number(row[key])||0),0));}
  function fmtCount(n){return Number(n||0).toLocaleString('en-US');}
  function text(s){return esc(String(s??''));}
  function row(label,v,strong=false){return `<div class="od-row${strong?' od-total':''}"><span>${text(label)}</span><b>${price(v)}</b></div>`;}
  function panel(title,body,extra=''){return `<section class="od-panel"><div class="od-panel-head"><h2>${text(title)}</h2>${extra}</div>${body}</section>`;}
  function table(headers,rows,foot=''){return `<div class="od-table"><table data-cz="off"><thead><tr>${headers.map(h=>`<th>${text(h)}</th>`).join('')}</tr></thead><tbody>${rows}</tbody>${foot}</table></div>`;}
  function empty(label){return `<div class="od-empty">${text(label)}</div>`;}
  function spec(label,value){return `<div class="od-spec"><small>${text(label)}</small><b>${label==='المقاس'?`<bdi dir="ltr">${text(value)}</bdi> سم`:text(value||'—')}</b></div>`;}
  function privileged(key){return user?.username==='admin'||user?.role==='super_admin'||Number(user?.[key]||0)===1;}
  window.printOrderDetailInvoice=function(id){
    const order=buildDisplayOrders(ordersData).find(o=>Number(o.id)===id || orderItems(o).some(i=>Number(i.id)===id));
    if(order) printSelectedInvoices([order]);
  };
  window.renderOrderDetailView=async function(){
    const id=getId(), view=document.getElementById('orderDetailView');
    if(!view)return;
    const back='<a class="od-back" href="orders_list.html">‹ كل الأوردرات</a>';
    document.body.classList.add('order-detail-mode'); view.hidden=false; view.innerHTML=back+empty('جاري تحميل تفاصيل الأوردر…');
    const order=ordersData.find(o=>Number(o.id)===id);
    if(!order){view.innerHTML=back+empty('الأوردر غير موجود في القائمة.');return;}
    const grouped=buildDisplayOrders(ordersData).find(o=>o.is_group&&orderItems(o).some(i=>Number(i.id)===id));
    const siblingItems=grouped?orderItems(grouped):[];
    const [finance, history, groupedLedger]=await Promise.allSettled([
      authFetch('/order-finance/'+id),authFetch('/order-status-history/'+id),grouped?authFetch('/order-payments/'+id):Promise.resolve(null)
    ]);
    const data=finance.status==='fulfilled'?finance.value:null;
    const costs=data?.costs||[], totals=data?.totals||{};
    const ledger=grouped?groupedLedger.value:data?.payments;
    const sales=Array.isArray(data?.sales)?data.sales[0]:null;
    const material=[order.paper_type,order.paperGrammage?fmtCount(order.paperGrammage)+' جم':''].filter(Boolean).join(' ');
    const specs=[['المقاس',[order.l,order.w,order.g].map(n=>fmtCount(n)).join(' × ')],['الكمية',fmtCount(order.qty)+' '+(order.product_type||'شنط')],['اللون',order.color],['الورق',material],['اليد',[order.handle,order.handle_type].filter(Boolean).join(' / ')],['الطباعة',order.printType],['الألوان',order.colorSpecs],['السلوفان',Number(order.has_lamination)?order.lamination_type||'موجود':'بدون']];
    const sides=[...new Map((grouped?.files||order.files||[]).filter(f=>Number(f.id)>0).map(f=>[Number(f.id),f])).values()];
    const costRows=costs.map(c=>`<tr><td><b>${text(c.label)}</b></td><td>${price(c.amount)}</td><td>${price(c.paid_amount)}</td><td>${price(c.remaining_amount)}</td><td>${financeCostStatus(c)}</td><td>${text(c.execution_partner_name||c.actor_name||'—')}</td></tr>`).join('');
    const costFoot=`<tfoot><tr><td>الإجمالي</td><td>${price(total(costs,'amount'))}</td><td>${price(total(costs,'paid_amount'))}</td><td>${price(total(costs,'remaining_amount'))}</td><td colspan="2"></td></tr></tfoot>`;
    const payRows=(ledger||[]).map(p=>`<tr><td>${text(p.payment_date)}</td><td>${price(p.amount)}</td><td>${text(p.method||'—')}</td><td>${text(p.created_by||'—')}</td></tr>`).join('');
    const paid=Number(grouped?grouped.paid_total:order.paid_amount)||0;
    const balance=Number(grouped?grouped.remaining_total:order.remaining_amount)||0;
    const selling=Number(grouped?grouped.total_price_display:totals.total_price??order.total_price)||0;
    const salesRows=grouped?[]:[...(sales?[row('خصومات البيع المسجّلة',sales.total_deductions),row('صافي البيع المسجّل',sales.total_sale),row('تكلفة البيع المسجّلة',sales.total_cost),row('الربح المسجّل',sales.net_profit,true),...(data?[row('تقدير الربح بخصم الشحن فقط',totals.expected_profit)]:[])]:data?[row('صافي البيع بعد الشحن',totals.sale_net),row('إجمالي التكاليف',totals.costs_total),row('الربح المتوقع',totals.expected_profit,true)]:[])];
    const differences=round(selling-paid-balance);
    const log=history.status==='fulfilled'?(history.value||[]).map(h=>`<div class="od-event"><b>${text(h.to_status||'—')}</b><small>${text(h.changed_at||h.created_at||'')} ${text(h.changed_by||'')}${h.note?' · '+text(h.note):''}</small></div>`).join(''):'';
    const fileRows=sides.map(f=>`<div class="od-file-actions"><b class="od-file-name">${text(fileDisplayName(f))}</b><div class="od-actions"><button type="button" class="btn" onclick="openOrderFile(${Number(f.id)})">فتح PDF</button><button type="button" class="btn" onclick="downloadOrderFile(${Number(f.id)},${jsAttrString(fileDisplayName(f))})">تحميل</button></div></div>`).join('');
    view.innerHTML=back+`<header class="od-heading"><div><div class="od-lead">أوردر #${text(order.order_display_no||grouped?.order_display_no||id)}${grouped?' · صنف '+fmtCount(order.item_no)+' من '+fmtCount(siblingItems.length):''}</div><h1>${text(order.custName||'تفاصيل الأوردر')}</h1><div class="od-meta"><span>${text(order.orderDate||'')}</span><bdi>${text(order.custPhone||'')}</bdi><span>${text(order.store_ref||'')}</span></div></div><div class="od-actions">${statusOptions(order)}<button class="btn" type="button" onclick="printOrderDetailInvoice(${id})">طباعة الفاتورة</button>${privileged('perm_calculator')?`<button class="btn" type="button" onclick="goToCalculatorFromOrder(${id})">الحاسبة</button>`:''}${privileged('perm_edit_order')?`<button class="btn od-primary" type="button" onclick="openEdit(${id})">تعديل الأوردر</button><button class="btn" type="button" onclick="openCosts(${id})">تعديل التكاليف</button>`:''}</div></header>`+
      (grouped?`<nav class="od-siblings" aria-label="أصناف الأوردر">${siblingItems.map(i=>`<a class="btn${Number(i.id)===id?' od-primary':''}" href="orders_list.html?detail=${Number(i.id)}" ${Number(i.id)===id?'aria-current="page"':''}>صنف ${fmtCount(i.item_no)}</a>`).join('')}</nav>`:'')+
      '<div class="od-columns"><div class="od-stack">'+
      panel('تفاصيل الأوردر',`<div class="od-panel-body"><div class="od-specs">${specs.map(a=>spec(...a)).join('')}</div>${order.custAddress?`<p class="od-note">العنوان: ${text(order.custAddress)}</p>`:''}${order.notes?`<p class="od-note">ملاحظات: ${text(order.notes)}</p>`:''}</div>`)+
      panel(grouped?'تكاليف الصنف':'التكاليف',data?(costs.length?table(['البند','المبلغ','المدفوع','الباقي','الحالة','الجهة'],costRows,costFoot):empty('لا توجد تكاليف مسجّلة')):empty('تعذّر تحميل التكاليف'),`<span class="od-lead">${data?fmtCount(costs.length)+' بند':''}</span>`)+
      panel(grouped?'دفعات الأوردر بالكامل':'دفعات العميل',ledger?(ledger.length?table(['التاريخ','المبلغ','الطريقة','بواسطة'],payRows,`<tfoot><tr><td>إجمالي الدفتر</td><td>${price(total(ledger,'amount'))}</td><td colspan="2"></td></tr></tfoot>`):empty('لا توجد دفعات في الدفتر')):empty('تعذّر تحميل الدفعات'),privileged('perm_edit_order')?`<button type="button" class="btn" onclick="openPaymentsModal(${id})">إضافة دفعة</button>`:'')+
      '</div><div class="od-stack">'+
      panel(grouped?'ملخص الأوردر بالكامل':'ملخص الفلوس',`<div class="od-panel-body">${row('سعر البيع',selling)}${row('المدفوع المسجّل',paid)}${row('الباقي المسجّل',balance,true)}${differences?row('فرق بين البيع والمدفوع والباقي',differences):''}${salesRows.join('')}</div>`)+
      panel('ملفات التصميم',fileRows?`<div class="od-panel-body">${fileRows}</div>`:empty('لا توجد ملفات PDF'))+
      panel('سجل الحالة',log?`<div class="od-panel-body">${log}</div>`:empty(history.status==='fulfilled'?'لا توجد حركات مسجّلة':'تعذّر تحميل سجل الحالة'))+
      '</div></div>';
  };
})();
