'use strict';
const {workshopWrite,stripMeta}=require('./workshop_activity');
const {roundMoney}=require('./accounting_rules');
const CASH=require('./workshop_cash');
const DAY=new Intl.DateTimeFormat('sv-SE',{timeZone:'Africa/Cairo',year:'numeric',month:'2-digit',day:'2-digit'});
const DAY_KEYS=['الأحد','الإثنين','الثلاثاء','الأربعاء','الخميس','الجمعة','السبت'];
const MAX_MONEY=100_000_000, MAX_QTY=100_000_000;
const F='id,entry_date,item_name,item_key,size,qty,order_id,order_label,rate_id,unit_price,mfg_total,unit_cost,valuation_kind,memo,created_at,created_by';
const trim=(value,max=150)=>String(value??'').trim().slice(0,max);
const defaultDate=()=>DAY.format(new Date());
const positiveDate=value=>{const raw=String(value||defaultDate());const parsed=new Date(raw+'T00:00:00Z');if(!/^\d{4}-\d{2}-\d{2}$/.test(raw)||!Number.isFinite(+parsed)||parsed.toISOString().slice(0,10)!==raw)throw fail('اختار تاريخ صحيح');return raw;};
const asKey=name=>name.normalize('NFKC').replace(/\s+/g,' ').toLowerCase();
const fail=(message,status=400)=>Object.assign(new Error(message),{status});
const has=v=>v!==undefined&&v!==null&&String(v).trim()!=='';
const n=v=>Number(v)||0;
const unit=v=>Math.round(v*1e6)/1e6;
function money(v,label,{optional=false,allowZero=false}={}){
  if(!has(v)){if(optional)return null;throw fail('اكتب '+label);}
  const parsed=Number(v); if(!Number.isFinite(parsed)||parsed>MAX_MONEY||parsed<0||(!allowZero&&parsed===0))throw fail(label+' غير صحيح');
  return unit(parsed);
}
function shifted(day,delta){return new Date(new Date(day+'T00:00:00Z').getTime()+delta*86400000).toISOString().slice(0,10);}
function weekOf(reference, configured='السبت'){
  const d=positiveDate(reference), i=DAY_KEYS.indexOf(configured==='الاثنين'?'الإثنين':configured), start=i<0?6:i;
  const day=new Date(d+'T00:00:00Z').getUTCDay(), from=shifted(d,-((day-start+7)%7));return {from,to:shifted(from,6)};
}
function calculateWeek(rows,wage){
  const qty=rows.reduce((a,x)=>a+n(x.qty),0), wages=roundMoney(wage), avg=qty>0?wages/qty:null;
  // Allocate rounded average labour by cumulative quantity, so cents reconcile with the wage total.
  const byItem=new Map(), byOrder=new Map();let avgQty=0,lastCost=0,totalCost=0,totalValue=0;
  for(const x of rows){
    const q=n(x.qty), manual=x.unit_cost!==null && x.unit_cost!==undefined;
    let cost;
    if(manual)cost=roundMoney(q*n(x.unit_cost));
    else{avgQty+=q;const next=roundMoney(avgQty*(avg||0));cost=roundMoney(next-lastCost);lastCost=next;}
    const price=roundMoney(n(x.mfg_total));totalCost+=cost;totalValue+=price;
    const size=trim(x.size,60);
    const k=(x.item_key||asKey(x.item_name||'شغل ورشة'))+(size?'|'+size:'');
    if(!byItem.has(k))byItem.set(k,{name:x.item_name||'شغل ورشة',size,qty:0,value:0,cost:0,manual_qty:0});
    const y=byItem.get(k);y.qty+=q;y.value+=price;y.cost+=cost;if(manual)y.manual_qty+=q;
    if(x.order_id){if(!byOrder.has(x.order_id))byOrder.set(x.order_id,{id:x.order_id,label:x.order_label||String(x.order_id),qty:0,workshop_cost:0});const o=byOrder.get(x.order_id);o.qty+=q;o.workshop_cost+=cost;}
  }
  const items=[...byItem.values()].map(y=>({...y,value:roundMoney(y.value),cost:roundMoney(y.cost),unit_cost:y.qty?unit(y.cost/y.qty):null,profit:roundMoney(y.value-y.cost)})).sort((a,b)=>a.name.localeCompare(b.name,'ar'));
  const orders=[...byOrder.values()].map(o=>({...o,workshop_cost:roundMoney(o.workshop_cost)}));
  return {qty,wages,avg_unit_cost:avg===null?null:unit(avg),manufacturing_value:roundMoney(totalValue),cost:qty?roundMoney(totalCost):null,profit:qty?roundMoney(totalValue-totalCost):null,items,orders};
}
async function ensureBooksSchema(runAsync){
  await runAsync(`CREATE TABLE IF NOT EXISTS workshop_output_prices (
    id INTEGER PRIMARY KEY AUTOINCREMENT,item_key TEXT NOT NULL,item_name TEXT NOT NULL,effective_date TEXT NOT NULL,
    unit_price REAL NOT NULL,unit_cost REAL,memo TEXT DEFAULT '',created_by TEXT DEFAULT '',created_at TEXT DEFAULT CURRENT_TIMESTAMP
  )`);
  await runAsync(`CREATE INDEX IF NOT EXISTS ix_workshop_output_prices_date ON workshop_output_prices(item_key,effective_date DESC,id DESC)`);
  await runAsync(`CREATE TABLE IF NOT EXISTS workshop_daily_output (
    id INTEGER PRIMARY KEY AUTOINCREMENT, entry_date TEXT NOT NULL, item_key TEXT NOT NULL,item_name TEXT NOT NULL,
    qty INTEGER NOT NULL CHECK(qty>0),order_id INTEGER,order_label TEXT,rate_id INTEGER,unit_price REAL NOT NULL,
    mfg_total REAL NOT NULL,unit_cost REAL,valuation_kind TEXT NOT NULL,memo TEXT DEFAULT '',created_by TEXT DEFAULT '',created_at TEXT DEFAULT CURRENT_TIMESTAMP
  )`);
  // المقاس نص حر اختياري (مثال: 20×30×10). بيتضاف بأمان لقاعدة قديمة.
  await runAsync(`ALTER TABLE workshop_daily_output ADD COLUMN size TEXT DEFAULT ''`).catch(() => {});
  await runAsync(`CREATE INDEX IF NOT EXISTS ix_workshop_daily_output_date ON workshop_daily_output(entry_date DESC,id DESC)`);
  await runAsync(`CREATE INDEX IF NOT EXISTS ix_workshop_daily_output_order ON workshop_daily_output(order_id)`);
}
function makeBooksQueries({runAsync,getAsync,allAsync,hasPerm,getCachedSetting,attachDisplayNoForRows,summarizeStoredGroupFinancials,getOrderIdsForDisplayNo}){
  const readMoney=u=>hasPerm(u,'perm_view_workshop_totals')||hasPerm(u,'perm_manage_workshop');
  const canLink=u=>hasPerm(u,'perm_view_orders');
  const orderMoney=u=>canLink(u)&&hasPerm(u,'perm_view_financial_totals');
  const safe=(name,fn)=>async(req,res)=>{try{return await fn(req,res);}catch(e){if(!e.status)console.error(name,e.code||e.message);return res.status(e.status||500).json({error:e.status?e.message:'تعذر تحميل أو حفظ بيانات الورشة'});}};
  const track=(req,sql,args)=>workshopWrite(runAsync,req,sql,args);
  const actor=req=>req.user?.full_name||req.user?.username||'النظام';
  const appliedRate=(key,date)=>getAsync(`SELECT id,unit_price,unit_cost FROM workshop_output_prices WHERE item_key=? AND effective_date<=? ORDER BY effective_date DESC,id DESC LIMIT 1`,[key,date]);
  const booksRange=(day)=>{const w=weekOf(day,getCachedSetting('workshop_week_start','السبت'));return [w,{from:shifted(w.from,-7),to:shifted(w.to,-7)}];};
  async function resolveOrder(id,withDisplay=true){
    const row=await getAsync(`SELECT id,group_code,order_scope,total_price FROM orders WHERE id=?`,[id]);
    if(!row||row.order_scope==='trader')return null;
    let rows=[row];
    if(row.group_code)rows=await allAsync(`SELECT id,group_code,total_price FROM orders WHERE group_code=? AND COALESCE(order_scope,'customer')<>'trader' ORDER BY COALESCE(item_no,1),id`,[row.group_code]);
    const leader=rows[0]||row;if(withDisplay)await attachDisplayNoForRows([leader],'id');
    return {id:leader.id,label:withDisplay?String(leader.order_display_no||leader.id):null,sale:typeof summarizeStoredGroupFinancials==='function'?summarizeStoredGroupFinancials(rows).total:roundMoney(rows.reduce((a,r)=>a+n(r.total_price),0))};
  }
  async function roll(w,user){
    const p=[w.from,w.to];
    const [rows,advance,payout]=await Promise.all([
      allAsync(`SELECT ${F} FROM workshop_daily_output WHERE entry_date BETWEEN ? AND ? ORDER BY entry_date ASC,id ASC`,p),
      getAsync(`SELECT COALESCE(SUM(amount),0) n FROM workshop_advances WHERE advance_date BETWEEN ? AND ?`,p),
      getAsync(`SELECT COALESCE(SUM(net_amount),0) n FROM workshop_payouts WHERE payout_date BETWEEN ? AND ?`,p)
    ]);
    const advances=roundMoney(n(advance?.n)), payouts=roundMoney(n(payout?.n));
    const basis=calculateWeek(rows,advances+payouts);
    let orders=[];
    if(orderMoney(user)){
      const resolved=await Promise.all(basis.orders.map(async o=>[o,await resolveOrder(o.id,false)]));const merged=new Map();
      for (const [o,ref] of resolved){const k=ref?.id||o.id;const cur=merged.get(k)||{id:k,label:ref?.label||o.label,qty:0,workshop_cost:0,order_value:ref?.sale??null};cur.qty+=o.qty;cur.workshop_cost=roundMoney(cur.workshop_cost+o.workshop_cost);merged.set(k,cur);}
      const attached=[...merged.values()];await attachDisplayNoForRows(attached.filter(o=>o.order_value!==null),'id','shown_order_number');
      orders=attached.map(({shown_order_number,...o})=>({...o,label:String(shown_order_number||o.label),profit:o.order_value===null?null:roundMoney(o.order_value-o.workshop_cost)}));
    }
    return {...basis,orders,w,advances,payouts};
  }
  return {
    output:safe('workshop output list',async(req,res)=>{
      const date=positiveDate(req.query.date);
      const [records,priceOptions]=await Promise.all([
        allAsync(`SELECT ${F} FROM workshop_daily_output WHERE entry_date=? ORDER BY id DESC`,[date]),
        allAsync(`WITH ranked AS (SELECT item_key,item_name,unit_price,unit_cost,ROW_NUMBER() OVER(PARTITION BY item_key ORDER BY effective_date DESC,id DESC) r FROM workshop_output_prices WHERE effective_date<=?)
          SELECT item_key,item_name,unit_price,unit_cost FROM ranked WHERE r=1 ORDER BY item_name`,[date])
      ]);
      const canView=readMoney(req.user);const canOrder=canLink(req.user);
      res.json({date,can_manage:hasPerm(req.user,'perm_workshop_output')||hasPerm(req.user,'perm_manage_workshop'),can_delete:hasPerm(req.user,'perm_workshop_output_delete')||hasPerm(req.user,'perm_workshop_output')||hasPerm(req.user,'perm_manage_workshop'),can_link_order:canOrder,finance_visible:canView,
        rows:records.map(x=>canView?{...x,order_id:canOrder?x.order_id:null,order_label:canOrder?x.order_label:null}:{id:x.id,item_name:x.item_name,size:x.size,qty:x.qty,entry_date:x.entry_date,memo:x.memo}),
        price_options:canView?priceOptions:priceOptions.map(({item_name,item_key})=>({item_name,item_key}))});
    }),
    saveOutput:safe('save workshop output',async(req,res)=>{
      const b=req.body||{},id=has(b.id)?Number(b.id):0;if(!Number.isSafeInteger(id)||id<0)throw fail('رقم سطر مش صحيح');
      const old=id?await getAsync(`SELECT ${F} FROM workshop_daily_output WHERE id=?`,[id]):null;if(id&&!old)throw fail('السطر مش موجود',404);
      const date=positiveDate(b.entry_date??old?.entry_date),name=trim(b.item_name??old?.item_name)||'شغل ورشة',key=asKey(name);
      const q=Number(b.qty??old?.qty);if(!Number.isSafeInteger(q)||q<=0||q>MAX_QTY)throw fail('اكتب كمية صحيحة أكبر من صفر');
      const same=!!old && old.item_key===key && old.entry_date===date;
      const active=same?null:await appliedRate(key,date);
      let price=money(b.unit_price,'سعر التصنيع',{optional:true,allowZero:true}),total=money(b.manufacturing_amount,'إجمالي التصنيع',{optional:true,allowZero:true}),mode='rate';
      if(price!==null && total!==null)throw fail('اكتب سعر الوحدة أو المبلغ الإجمالي، مش الاتنين');
      let rateId=null;
      if(total!==null){price=unit(total/q);mode='fixed';}
      else if(price!==null)mode='manual';
      else if(same){price=old.unit_price;rateId=old.rate_id;mode=old.valuation_kind;if(mode==='fixed'){total=old.mfg_total;price=unit(total/q);}}
      else if(active){price=active.unit_price;rateId=active.id;}
      else throw fail('سجّل سعر التصنيع للبند أو اكتب المبلغ الإجمالي');
      const amount=roundMoney(total??price*q);if(!Number.isFinite(amount)||amount>MAX_MONEY)throw fail('إجمالي التصنيع أكبر من الحد المسموح');
      let cost;
      if(Object.hasOwn(b,'unit_cost'))cost=money(b.unit_cost,'تكلفة الوحدة',{optional:true,allowZero:true});
      else if(same)cost=old.unit_cost;
      else cost=active?.unit_cost??null;
      let orderId=old?.order_id??null,orderLabel=old?.order_label??null;
      if(Object.hasOwn(b,'order_id')){
        if(!canLink(req.user))throw fail('مش مسموح لك تربط أوردر',403);
        if(!has(b.order_id)){orderId=orderLabel=null;}
        else{const raw=Number(b.order_id);if(!Number.isSafeInteger(raw)||raw<1)throw fail('اختار أوردر صحيح');const found=await resolveOrder(raw);if(!found)throw fail('الأوردر مش موجود أو مش متاح',404);orderId=found.id;orderLabel=found.label;}
      }
      const size=trim(b.size??old?.size,60);
      const vals=[date,key,name,size,q,orderId,orderLabel,rateId,price,amount,cost,mode,trim(b.memo??old?.memo,500)];
      const cols='entry_date,item_key,item_name,size,qty,order_id,order_label,rate_id,unit_price,mfg_total,unit_cost,valuation_kind,memo';
      const out=id?await track(req,`UPDATE workshop_daily_output SET ${cols.split(',').map(k=>k+'=?').join(',')} WHERE id=?`,[...vals,id]):await track(req,`INSERT INTO workshop_daily_output (${cols},created_by) VALUES (${vals.map(()=>'?').join(',')},?)`,[...vals,actor(req)]);
      if(id&&!out.changes)throw fail('السطر مش موجود',404);
      return res.json({success:true,id:id||out.lastID});
    }),
    deleteOutput:safe('delete workshop output',async(req,res)=>{
      const id=Number(req.params.id);if(!Number.isSafeInteger(id)||id<=0)throw fail('رقم سطر مش صحيح');
      if(!await getAsync(`SELECT id FROM workshop_daily_output WHERE id=?`,[id]))throw fail('السطر مش موجود',404);
      await track(req,`DELETE FROM workshop_daily_output WHERE id=?`,[id]);res.json({success:true});
    }),
    prices:safe('workshop output prices',async(req,res)=>{
      const rows=await allAsync(`SELECT * FROM workshop_output_prices ORDER BY effective_date DESC,id DESC LIMIT 500`);
      res.json({today:defaultDate(),rows:rows.map(stripMeta),can_manage:hasPerm(req.user,'perm_workshop_rates')||hasPerm(req.user,'perm_manage_workshop')});
    }),
    savePrice:safe('save workshop output price',async(req,res)=>{
      const b=req.body||{},name=trim(b.item_name);if(!name)throw fail('اكتب اسم بند الشغل');
      const price=money(b.unit_price,'سعر التصنيع',{allowZero:true}),cost=money(b.unit_cost,'تكلفة الوحدة',{optional:true,allowZero:true});
      const i=await track(req,`INSERT INTO workshop_output_prices (item_key,item_name,effective_date,unit_price,unit_cost,memo,created_by) VALUES (?,?,?,?,?,?,?)`,[asKey(name),name,positiveDate(b.effective_date),price,cost,trim(b.memo,500),actor(req)]);
      res.json({success:true,id:i.lastID});
    }),
    orderOptions:safe('workshop output order link options',async(req,res)=>{
      if(!canLink(req.user))throw fail('مش مسموح لك تشوف الأوردرات',403);
      const q=trim(req.query.q,60).replace(/[٠-٩]/g,x=>String(x.charCodeAt(0)-1632)).replace(/[۰-۹]/g,x=>String(x.charCodeAt(0)-1776));
      let matchIds=[];
      if(/^#?\s*\d+$/.test(q) && typeof getOrderIdsForDisplayNo==='function')matchIds=await getOrderIdsForDisplayNo(Number(q.replace(/[^0-9]/g,'')));
      const extra=matchIds.length?' OR o.id IN ('+matchIds.map(()=>'?').join(',')+')':'';
      const rows=await allAsync(`SELECT o.id,o.custName,COALESCE(o.group_code,'') group_code FROM orders o WHERE COALESCE(o.order_scope,'customer')<>'trader'
        AND (COALESCE(o.group_code,'')='' OR COALESCE(o.item_no,1)=1) AND (?='' OR instr(CAST(o.id AS TEXT),?)>0 OR instr(COALESCE(o.custName,''),?)>0 OR instr(COALESCE(o.store_ref,''),?)>0${extra})
        ORDER BY o.id DESC LIMIT 200`,[q,q,q,q,...matchIds]);
      await attachDisplayNoForRows(rows,'id');res.json({orders:rows.map(x=>({id:x.id,label:String(x.order_display_no||x.id),customer:x.custName||''}))});
    }),
    accounts:safe('workshop separate books',async(req,res)=>{
      const [w,previous]=booksRange(req.query.day);
      const [week,prior,periodCash,cashAll,cashTypes,ledger]=await Promise.all([
        roll(w,req.user),roll(previous,req.user),CASH.summarizeWorkshopCash(getAsync,w),CASH.summarizeWorkshopCash(getAsync),
        allAsync(`SELECT entry_kind,ROUND(SUM(delta),2) value FROM workshop_cash_ledger WHERE entry_date BETWEEN ? AND ? GROUP BY entry_kind`,[w.from,w.to]),
        allAsync(`SELECT id,entry_date,entry_kind,delta,note,created_by FROM workshop_cash_ledger WHERE entry_date BETWEEN ? AND ? ORDER BY entry_date DESC,id DESC LIMIT 300`,[w.from,w.to])
      ]);
      const typed=Object.fromEntries(cashTypes.map(r=>[r.entry_kind,n(r.value)]));
      res.json({today:defaultDate(),week,previous:prior,can_cash:hasPerm(req.user,'perm_manage_workshop_capital')||hasPerm(req.user,'perm_manage_workshop'),
        cash:{balance:cashAll.net,period_balance:periodCash.net,inflows:periodCash.inflows,outflows:periodCash.outflows,
          income:roundMoney(n(typed.production_in)+n(typed.income_in)),costs:periodCash.costs,paid_workers:roundMoney(week.advances+week.payouts),ledger}});
    }),
  };
}
module.exports={ensureBooksSchema,makeBooksQueries,calculateWeek,weekOf};
