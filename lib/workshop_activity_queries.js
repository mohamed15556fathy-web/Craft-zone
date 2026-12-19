'use strict';
const {activityKinds,fieldLabels}=require('./workshop_activity');
const ACTOR="CASE WHEN COALESCE(actor_username,'')<>'' THEN 'user:'||actor_username WHEN COALESCE(actor,'')<>'' THEN 'legacy:'||actor ELSE '' END";
const dayFmt=new Intl.DateTimeFormat('sv-SE',{timeZone:'Africa/Cairo',year:'numeric',month:'2-digit',day:'2-digit'});
const dayPattern=/^\d{4}-\d{2}-\d{2}$/;
const exportLimit=25000;
function boundary(day,next=false){
  const nominal=new Date(day+'T00:00:00.000Z');
  if(!dayPattern.test(day)||!Number.isFinite(+nominal)||nominal.toISOString().slice(0,10)!==day) throw new Error('اختار تاريخ صحيح');
  const t=nominal.getTime()+(next?86400000:0), dayKey=new Date(t).toISOString().slice(0,10);
  // Find the first second of the Cairo day, including a skipped local midnight when DST starts.
  let lo=(t-86400000)/1000,hi=(t+86400000)/1000;
  while(lo<hi){const mid=Math.floor((lo+hi)/2);if(dayFmt.format(new Date(mid*1000))<dayKey)lo=mid+1;else hi=mid;}
  return new Date(lo*1000).toISOString();
}
function queryParts(q={}) {
  const args=[], cond=[];
  const param=(s,c,v)=>{if(v!==undefined&&v!==null&&v!==''){cond.push(s);args.push(c(v));}};
  const f=String(q.from||''),t=String(q.to||'');
  if(f&&t&&f>t) throw new Error('تاريخ البداية لازم يكون قبل تاريخ النهاية');
  if(f){cond.push('(occurred_at>=? OR (occurred_at IS NULL AND effective_date>=?))');args.push(boundary(f),f);}
  if(t){cond.push('(occurred_at<? OR (occurred_at IS NULL AND effective_date<=?))');args.push(boundary(t,true),t);}
  if(q.worker==='none') cond.push('COALESCE(worker_id,0)=0');
  else if(q.worker!==undefined&&q.worker!=='') {const id=Number(q.worker);if(!Number.isSafeInteger(id)||id<1) throw new Error('اختار صنايعي صحيح');cond.push('worker_id=?');args.push(id);}
  if(q.kind && !Object.hasOwn(activityKinds,String(q.kind))) throw new Error('اختار نوع حركة صحيح');
  param('kind=?',String,q.kind); param(`(${ACTOR})=?`,v=>String(v).slice(0,250),q.actor);
  const term=String(q.q||'').trim().slice(0,150);
  if(term){
    const matches=Object.entries(activityKinds).filter(([,title])=>title.includes(term)).map(([key])=>key);
    cond.push("(instr(lower(COALESCE(worker_name,'')||' '||COALESCE(actor,'')||' '||COALESCE(actor_username,'')||' '||COALESCE(origin,'')||' '||COALESCE(reason,'')||' '||COALESCE(before_json,'')||' '||COALESCE(after_json,'')||' '||COALESCE(CAST(amount AS TEXT),'')),lower(?))>0"+(matches.length?` OR kind IN (${matches.map(()=>'?').join(',')})`:'')+')');
    args.push(term,...matches);
  }
  return { where:cond.length?' WHERE '+cond.join(' AND '):'', args };
}
const FIELDS=`id,kind,worker_id,worker_name,effective_date,occurred_at,actor,actor_username,origin,device,amount,hours,reason,before_json,after_json,imported`;
const SORT=`ORDER BY COALESCE(occurred_at,effective_date,'') DESC,id DESC`;
function readJSON(s){try{return s?JSON.parse(s):null;}catch(_){return null;}}
function humanValue(key,value){
  if(value==null||value==='') return '—';
  if(['is_active','collected'].includes(key)) return key==='is_active'?(Number(value)?'شغّال':'موقوف'):(Number(value)?'اتحصل':'لم يُحصّل');
  const labels={hourly:'بالساعة',daily:'باليومية',work:'يومية أو ساعات',piece:'مقاولة',handle:'تركيب يد',handle_mounter:'تركيب يد',craftsman:'صنايعي',money:'فلوس',hours:'ساعات',approved:'معتمد',capital_in:'إضافة رأس مال',capital_out:'سحب رأس مال',adjust_in:'تسوية بالزيادة',adjust_out:'تسوية بالنقص',income_in:'تحصيل شغل',rate:'السعر الساري',manual:'سعر يدوي للوحدة',fixed:'إجمالي يدوي'};
  return Object.hasOwn(labels,value)?labels[value]:String(value);
}
function compactSnapshots(before,after){
  const k=[...new Set([...Object.keys(before||{}),...Object.keys(after||{})])];
  const fields=k.filter(key=>before==null||after==null||before[key]!==after[key]);
  const list=obj=>obj?fields.map(key=>`${fieldLabels[key]||key}: ${humanValue(key,obj[key])}`).join(' | '):'';
  return [list(before),list(after)];
}
function rowView(r){
  const {before_json,after_json,...row}=r;
  const [before,after]=compactSnapshots(readJSON(before_json),readJSON(after_json));
  return {...row,kind_label:activityKinds[row.kind]||row.kind,before,after};
}
function cell(v){
  let text=String(v??'');
  if(typeof v!=='number' && /^[\s\u200b\ufeff]*[=+\-@]/u.test(text))text="'"+text;
  return '"'+text.replaceAll('"','""')+'"';
}
const timeFmt=new Intl.DateTimeFormat('sv-SE',{timeZone:'Africa/Cairo',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'});
function csv(rows){
  const header=['التاريخ والوقت (القاهرة)','تاريخ الحركة','الصنايعي','النوع','المبلغ بالجنيه','الساعات','السبب','المستخدم','اسم الدخول','المصدر','الجهاز','المقاس','قبل','بعد','السجل'];
  return '\ufeff'+[header,...rows.map(r=>{const x=rowView(r);return [x.occurred_at?timeFmt.format(new Date(x.occurred_at)):'',x.effective_date,x.worker_name,x.kind_label,x.amount,x.hours,x.reason,x.actor,x.actor_username,x.origin,x.device,String((x.after&&x.after.size)||(x.before&&x.before.size)||'').trim(),x.before,x.after,x.imported?'بيانات قديمة':'حركة مسجّلة'];})].map(row=>row.map(cell).join(',')).join('\r\n')+'\r\n';
}
function makeActivityQueries({getAsync,allAsync}){
  async function list(req,res){
    let spec;try{spec=queryParts(req.query);}catch(e){return res.status(400).json({error:e.message});}
    try{
      const n=await getAsync(`SELECT COUNT(*) AS n FROM workshop_activity${spec.where}`,spec.args);
      const size=50,total=Number(n?.n||0), max=Math.max(1,Math.ceil(total/size));
      const page=Math.min(max,Math.max(1,Math.floor(Number(req.query.page)||1)));
      const rows=await allAsync(`SELECT ${FIELDS} FROM workshop_activity${spec.where} ${SORT} LIMIT ? OFFSET ?`,[...spec.args,size,(page-1)*size]);
      const payload={rows:rows.map(rowView),page,pages:max,total};
      if(req.query.meta==='1'){
        const [workers,actors]=await Promise.all([
          allAsync(`WITH w AS (SELECT worker_id,MAX(id) AS last_id FROM workshop_activity WHERE worker_id>0 GROUP BY worker_id)
            SELECT w.worker_id AS id,coalesce(current.name,event.worker_name) AS name FROM w JOIN workshop_activity event ON event.id=w.last_id LEFT JOIN workshop_workers current ON current.id=w.worker_id ORDER BY name`),
          allAsync(`SELECT (${ACTOR}) AS id, MAX(actor) AS name, MAX(actor_username) AS username FROM workshop_activity WHERE COALESCE(actor,'')<>'' GROUP BY (${ACTOR}) ORDER BY name`)
        ]);
        payload.filters={workers,actors,kinds:activityKinds};
      }
      return res.json(payload);
    }catch(err){console.error('workshop activity list failed:',err.code||err.message);return res.status(500).json({error:'تعذر تحميل سجل الورشة'});}
  }
  async function exportCsv(req,res){
    let spec;try{spec=queryParts(req.query);}catch(e){return res.status(400).json({error:e.message});}
    try{
      const rows=await allAsync(`SELECT ${FIELDS} FROM workshop_activity${spec.where} ${SORT} LIMIT ?`,[...spec.args,exportLimit+1]);
      if(rows.length>exportLimit)return res.status(400).json({error:'السجل كبير للتصدير مرة واحدة. اختار فترة أقصر.'});
      res.set({'Content-Type':'text/csv; charset=utf-8','Content-Disposition':'attachment; filename="workshop-activity.csv"','Cache-Control':'private, no-store'});
      return res.send(csv(rows));
    }catch(err){console.error('workshop activity export failed:',err.code||err.message);return res.status(500).json({error:'تعذر تصدير سجل الورشة'});}
  }
  return {list,exportCsv};
}
module.exports={makeActivityQueries,boundary,queryParts,rowView,csv};
