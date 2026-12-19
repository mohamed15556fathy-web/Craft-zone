'use strict';
const { randomUUID } = require('node:crypto');

// Only operational fields. Never store phone numbers, identity numbers, IPs or raw user agents.
const SOURCES = {
  workshop_workers: { base:'worker', who:'name', effective:'start_date', fields:['name','job_title','worker_kind','pay_type','hourly_rate','daily_wage','handle_rate','piece_rate','default_hours','is_active'] },
  workshop_attendance: { base:'attendance', date:'work_date', amount:'amount', hours:'hours', fields:['work_date','pay_type','entry_kind','hours','hourly_rate','day_fraction','daily_wage','piece_qty','piece_rate','fixed_amount','size_note','extra_amount','deduction_amount','amount','note'] },
  workshop_advances: { base:'advance', date:'advance_date', amount:'amount', fields:['advance_date','amount','note'] },
  workshop_deductions: { base:'deduction', date:'ded_date', amount:'amount', hours:'hours', reason:'reason', fields:['ded_date','mode','hours','rate','amount','reason'] },
  workshop_payouts: { base:'payout', date:'payout_date', amount:'net_amount', fields:['payout_date','period_from','period_to','earned_amount','advances_amount','bonus_amount','deduction_amount','net_amount','note'] },
  workshop_week_approvals: { base:'approval', date:'week_to', by:'approved_by', created:'approved_at', fields:['week_from','week_to','status','note','approved_at'] },
  workshop_costs: { base:'cost', date:'cost_date', amount:'total_amount', noWorker:true, fields:['cost_date','cost_type','item_name','qty','unit','unit_price','total_amount','note'] },
  workshop_production: { base:'production', date:'prod_date', amount:'total_amount', noWorker:true, fields:['prod_date','job_name','qty','unit_price','total_amount','cost_amount','profit_amount','status','collected','note'] },
  workshop_cash_ledger: { base:'cash', date:'entry_date', amount:'delta', noWorker:true, manual:true, fields:['entry_date','entry_kind','delta','note'] },
  workshop_daily_output: { base:'daily_output', date:'entry_date', amount:'mfg_total', noWorker:true, fields:['entry_date','item_name','size','qty','order_label','unit_price','mfg_total','unit_cost','valuation_kind','memo'], reason:'memo' },
  workshop_output_prices: { base:'output_rate', date:'effective_date', amount:'unit_price', noWorker:true, fields:['effective_date','item_name','unit_price','unit_cost','memo'], reason:'memo' },
};
for (const cfg of Object.values(SOURCES)) if(!cfg.noWorker&&!cfg.who) cfg.fields.push('worker_name');
const WORKER_STATUS=['is_active'];
const WORKER_RATES=['pay_type','hourly_rate','daily_wage','handle_rate','piece_rate'];
const WORKER_PROFILE=['name','job_title','worker_kind','default_hours'];
const activityKinds={
  worker_add:'إضافة صنايعي',worker_stop:'إيقاف صنايعي',worker_resume:'إعادة تشغيل صنايعي',worker_remove:'حذف صنايعي',worker_change:'تعديل بيانات صنايعي',rate_change:'تعديل أجر',
  attendance_add:'تسجيل يومية أو ساعات',attendance_change:'تعديل يومية أو ساعات',attendance_remove:'إلغاء يومية أو ساعات',
  piece_add:'تسجيل مقاولة',piece_change:'تعديل مقاولة',piece_remove:'إلغاء مقاولة',handle_add:'تسجيل تركيب يد',handle_change:'تعديل تركيب يد',handle_remove:'إلغاء تركيب يد',
  advance_add:'تسجيل سلفة',advance_change:'تعديل سلفة',advance_remove:'إلغاء سلفة',deduction_add:'تسجيل خصم',deduction_change:'تعديل خصم',deduction_remove:'إلغاء خصم',
  payout_add:'تسجيل قبض',payout_change:'تعديل قبض',payout_remove:'إلغاء قبض',approval_add:'اعتماد أسبوع',approval_change:'تحديث اعتماد أسبوع',approval_remove:'إلغاء اعتماد أسبوع',
  cost_add:'مصروف ورشة',cost_change:'تعديل مصروف ورشة',cost_remove:'إلغاء مصروف ورشة',production_add:'تسجيل إنتاج',production_change:'تعديل إنتاج',production_remove:'إلغاء إنتاج',
  daily_output_add:'تسجيل إنتاج يومي',daily_output_change:'تعديل إنتاج يومي',daily_output_remove:'إلغاء إنتاج يومي',output_rate_add:'تسعير بند بتاريخ سريان',output_rate_change:'تعديل تسعير بند',output_rate_remove:'إلغاء تسعير بند',
  production_collect:'تحصيل إنتاج',production_uncollect:'إلغاء تحصيل إنتاج',cash_in:'دخول خزنة الورشة',cash_out:'خروج خزنة الورشة',cash_change:'تعديل حركة خزنة',cash_remove:'إلغاء حركة خزنة',
};
const fieldLabels={fixed_amount:'المبلغ الحر',size_note:'المقاس',effective_date:'تاريخ السريان',order_label:'الأوردر المرتبط',mfg_total:'إجمالي التصنيع',unit_cost:'تكلفة الوحدة',valuation_kind:'أساس السعر',memo:'الملاحظة',worker_name:'الصنايعي',approved_at:'وقت الاعتماد',name:'الاسم',job_title:'الشغلانة',worker_kind:'الفئة',pay_type:'نظام الحساب',hourly_rate:'سعر الساعة',daily_wage:'سعر اليومية',handle_rate:'سعر الألف يد',piece_rate:'سعر القطعة',default_hours:'ساعات اليوم',is_active:'الحالة',work_date:'يوم الشغل',entry_kind:'نوع الشغل',hours:'الساعات',day_fraction:'جزء اليوم',piece_qty:'العدد',extra_amount:'إضافي',deduction_amount:'الخصم',amount:'المبلغ',note:'الملاحظة',advance_date:'تاريخ السلفة',ded_date:'تاريخ الخصم',mode:'طريقة الخصم',rate:'السعر',reason:'السبب',payout_date:'تاريخ القبض',period_from:'أول الفترة',period_to:'آخر الفترة',earned_amount:'المستحق',advances_amount:'السلف',bonus_amount:'المكافأة',net_amount:'صافي القبض',week_from:'أول الأسبوع',week_to:'آخر الأسبوع',status:'الحالة',cost_date:'تاريخ المصروف',cost_type:'بند التكلفة',item_name:'اسم البند',qty:'الكمية',unit:'الوحدة',unit_price:'سعر الوحدة',total_amount:'الإجمالي',prod_date:'تاريخ الإنتاج',job_name:'الشغلانة',cost_amount:'التكلفة',profit_amount:'الربح',collected:'اتحصل',entry_date:'تاريخ الحركة',delta:'داخل / خارج'};
const literal = text => `'${String(text).replaceAll("'","''")}'`;
const col = (side,key) => key ? `${side}.${key}` : 'NULL';
const day = (side,cfg) => col(side,cfg.date || cfg.effective);
const by = (side,cfg) => `${side}.${cfg.by || 'created_by'}`;
function whoId(side,cfg){return cfg.noWorker?'NULL':`${side}.${cfg.who?'id':'worker_id'}`;}
function whoName(side,cfg){return cfg.noWorker?'NULL':`${side}.${cfg.who||'worker_name'}`;}
function reason(side,cfg){return cfg.who?'NULL':`${side}.${cfg.reason||'note'}`;}
function snapshots(side,fields){return `json_object(${fields.map(key=>`${literal(key)},${col(side,key)}`).join(',')})`;}
function differs(fields){return fields.map(key=>`old.${key} IS NOT new.${key}`).join(' OR ');}
function transferKind(side,type){return type==='add'?`CASE WHEN ${side}.delta>=0 THEN 'cash_in' ELSE 'cash_out' END`:literal(`cash_${type}`);}
function kindFor(cfg,side,type){
  if(cfg.base==='cash') return transferKind(side,type);
  if(cfg.base==='attendance') return `CASE ${side}.entry_kind WHEN 'piece' THEN 'piece_${type}' WHEN 'handle' THEN 'handle_${type}' ELSE 'attendance_${type}' END`;
  return literal(`${cfg.base}_${type}`);
}
const INSERT_COLS='source_table, source_id, kind, worker_id, worker_name, effective_date, occurred_at, actor, actor_username, origin, device, amount, hours, reason, before_json, after_json, imported';
const nowSql="strftime('%Y-%m-%dT%H:%M:%fZ','now')";
function sqlValues({ table,cfg,side,kind,meta='NULL',old='NULL',current='NULL',historical=false }) {
  const occurred=historical?`strftime('%Y-%m-%dT%H:%M:%fZ',${side}.${cfg.created||'created_at'})`:nowSql;
  const attr=k=>`json_extract(${meta},'$.${k}')`;
  return [literal(table),`${side}.id`,kind,whoId(side,cfg),whoName(side,cfg),day(side,cfg),occurred,
    historical?by(side,cfg):`coalesce(${attr('actor')},${side==='new' && old==='NULL'?by(side,cfg):"'النظام'"})`,
    attr('username'),attr('source'),attr('device'),col(side,cfg.amount),col(side,cfg.hours),reason(side,cfg),old,current,historical?'1':'0'].join(',');
}
async function ensureWorkshopActivity({runAsync,addColumnIfMissing,runOnce}) {
  await runAsync(`CREATE TABLE IF NOT EXISTS workshop_activity (
    id INTEGER PRIMARY KEY AUTOINCREMENT, source_table TEXT NOT NULL, source_id INTEGER NOT NULL,
    kind TEXT NOT NULL, worker_id INTEGER, worker_name TEXT, effective_date TEXT, occurred_at TEXT,
    actor TEXT, actor_username TEXT, origin TEXT, device TEXT, amount REAL, hours REAL, reason TEXT,
    before_json TEXT, after_json TEXT, imported INTEGER NOT NULL DEFAULT 0
  )`);
  await runAsync(`CREATE INDEX IF NOT EXISTS ix_workshop_activity_date ON workshop_activity(occurred_at DESC,id DESC)`);
  await runAsync(`CREATE INDEX IF NOT EXISTS ix_workshop_activity_worker ON workshop_activity(worker_id,occurred_at DESC)`);
  await runAsync(`CREATE UNIQUE INDEX IF NOT EXISTS ix_workshop_activity_import ON workshop_activity(source_table,source_id) WHERE imported=1`);
  await runOnce('workshop_activity_optional_piece_fields_v2',async()=>{
    for(const kind of ['i','u','d']) await runAsync(`DROP TRIGGER IF EXISTS wa_workshop_attendance_${kind}`);
  });
  for (const [table,cfg] of Object.entries(SOURCES)) {
    await addColumnIfMissing(table,'_ws_activity','TEXT DEFAULT NULL');
    const insert=newMeta=>sqlValues({table,cfg,side:'new',kind:kindFor(cfg,'new','add'),meta:newMeta,current:snapshots('new',cfg.fields)});
    const remove=sqlValues({table,cfg,side:'old',kind:kindFor(cfg,'old','remove'),meta:`case when json_extract(old._ws_activity,'$.deleting')=1 then old._ws_activity end`,old:snapshots('old',cfg.fields)});
    const updateMeta='case when new._ws_activity is not old._ws_activity then new._ws_activity end';
    const log=(name,operation,when,values)=>runAsync(`CREATE TRIGGER IF NOT EXISTS wa_${table}_${name} AFTER ${operation} ON ${table} ${when?'WHEN '+when:''}
      BEGIN INSERT INTO workshop_activity (${INSERT_COLS}) VALUES (${values}); END`);
    await log('i','INSERT',cfg.manual?'coalesce(new.is_auto,0)=0':'',insert('new._ws_activity'));
    await log('d','DELETE',cfg.manual?'coalesce(old.is_auto,0)=0':'',remove);
    const update = (label, fields, kind, guard='')=>log(label,'UPDATE',`(${differs(fields.filter(k=>k!=='worker_name'))}${fields.includes('worker_name')?' OR old.worker_id IS NOT new.worker_id':''}${cfg.base==='approval'?" OR new._ws_activity IS NOT old._ws_activity":''}) ${guard}`,
      sqlValues({table,cfg,side:'new',kind,meta:updateMeta,old:snapshots('old',fields),current:snapshots('new',fields)}));
    if (cfg.who) {
      await update('u_rates',WORKER_RATES,literal('rate_change'));
      await update('u_status',WORKER_STATUS,"CASE WHEN new.is_active=1 THEN 'worker_resume' ELSE 'worker_stop' END");
      await update('u_profile',WORKER_PROFILE,literal('worker_change'));
    } else if(cfg.base==='production') {
      const fields=cfg.fields.filter(k=>k!=='collected');
      await update('u_collect',['collected','total_amount'],"CASE WHEN new.collected=1 THEN 'production_collect' ELSE 'production_uncollect' END",'AND old.collected IS NOT new.collected');
      await update('u',fields,literal('production_change'));
    } else {
      const editGuard=cfg.manual?'AND coalesce(new.is_auto,0)=0':'';
      await update('u',cfg.fields,kindFor(cfg,'new','change'),editGuard);
    }
    // Carry the actor into the delete trigger without a second transaction or a mutable shared session context.
    await runAsync(`CREATE VIEW IF NOT EXISTS wa_delete_${table} AS SELECT id, _ws_activity FROM ${table}`);
    await runAsync(`CREATE TRIGGER IF NOT EXISTS wa_delete_${table}_write INSTEAD OF INSERT ON wa_delete_${table}
      BEGIN UPDATE ${table} SET _ws_activity=NEW._ws_activity WHERE id=NEW.id;
      DELETE FROM ${table} WHERE id=NEW.id; END`);
  }
  await runOnce('workshop_activity_backfill_v1', async () => {
    for (const [table,cfg] of Object.entries(SOURCES)) {
      const values=sqlValues({table,cfg,side:'s',kind:kindFor(cfg,'s','add'),current:snapshots('s',cfg.fields),historical:true});
      await runAsync(`INSERT OR IGNORE INTO workshop_activity (${INSERT_COLS}) SELECT ${values} FROM ${table} s ${cfg.manual?'WHERE coalesce(s.is_auto,0)=0':''}`);
    }
  });
}
function makeMetadata(req,deleting=false) {
  const ua=String(req?.headers?.['user-agent']||'');
  const app=/craftzone-app/i.test(String(req?.headers?.['x-client']||'')) || /\bDart\/.*dart:io/i.test(ua);
  const web=/Mozilla\//i.test(ua);
  const source=app?'الأبليكيشن':web?'الويب':ua?'مصدر آخر':null;
  const platform=/Android/i.test(ua)?'Android':/iPhone|iPad/i.test(ua)?'iOS':/Windows/i.test(ua)?'Windows':/Macintosh/i.test(ua)?'macOS':/Linux/i.test(ua)?'Linux':null;
  const browser=/Edg\//i.test(ua)?'Edge':/Chrome\//i.test(ua)?'Chrome':/Firefox\//i.test(ua)?'Firefox':/Safari\//i.test(ua)?'Safari':null;
  return JSON.stringify({ actor:req?.user?.full_name||req?.user?.username||'النظام',username:req?.user?.username||null,source,device:[platform,web?browser:null].filter(Boolean).join(' / ')||null,deleting:+deleting,nonce:randomUUID() });
}
function workshopWrite(runAsync,req,sql,params=[]) {
  const insert=/^(INSERT\s+INTO\s+(\w+)\s*\()/i.exec(sql);
  if (insert && SOURCES[insert[2]]) {
    sql=sql.replace(insert[0],insert[0]+'_ws_activity, ').replace(/\bVALUES\s*\(/i,'VALUES (?,').replace(/DO UPDATE SET\s+/i,'DO UPDATE SET _ws_activity=excluded._ws_activity, ');
    return runAsync(sql,[makeMetadata(req),...params]);
  }
  const update=/^UPDATE\s+(\w+)\s+SET\s+/i.exec(sql);
  if(update && SOURCES[update[1]]) return runAsync(sql.replace(update[0],update[0]+'_ws_activity=?, '),[makeMetadata(req),...params]);
  const del=/^DELETE\s+FROM\s+(\w+)\s+WHERE\s+([\s\S]+)$/i.exec(sql);
  if(del && SOURCES[del[1]]) return runAsync(`INSERT INTO wa_delete_${del[1]} (id,_ws_activity) SELECT id, ? FROM ${del[1]} WHERE ${del[2]}`,[makeMetadata(req,true),...params]);
  throw new Error('Untracked workshop write shape');
}
function stripMeta(row) { if(!row) return row; const clean={...row};delete clean._ws_activity;return clean; }
module.exports={ensureWorkshopActivity,workshopWrite,stripMeta,activityKinds,fieldLabels};
