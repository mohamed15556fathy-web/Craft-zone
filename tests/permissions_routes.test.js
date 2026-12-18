'use strict';
const test=require('node:test');const assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path');
const root=path.resolve(__dirname,'..');
// كل مسار كتابة لازم يكون واقف على صلاحية على مستوى المسار،
// إلا المسارات الشخصية دي (جلسة/دخول/تاجر لحسابه).
const SELF_SERVICE=new Set(['/login','/logout','/session-refresh','/session-ping','/session-location','/change-my-password','/set-theme']);
const TRADER_PREFIX='/trader/';
function scan(){
  const files=['server.js',...fs.readdirSync(root).filter(f=>/^module_.*\.js$/.test(f))];
  const out=[];
  for(const file of files){
    const s=fs.readFileSync(path.join(root,file),'utf8');
    const varmap={};
    for(const m of s.matchAll(/const\s+(\w+)\s*=\s*require(?:Any)?Perm\(([^)]*)\)/g))varmap[m[1]]=[...m[2].matchAll(/'([^']+)'/g)].map(x=>x[1]);
    for(const m of s.matchAll(/\n\s*app\.(get|post|put|patch|delete)\(\s*'([^']+)'/g)){
      const start=m.index, next=s.indexOf('\n  app.',start+5), body=s.slice(start,next<0?s.length:next), head=body.slice(0,600);
      const literal=[...head.matchAll(/require(?:Any)?Perm\(\s*'([^']+)'/g)].map(x=>x[1]);
      const vars=Object.keys(varmap).filter(v=>new RegExp('[,\\s(]'+v+'\\s*[,)]').test(head));
      const perms=literal.concat(...vars.map(v=>varmap[v]));
      out.push({file,method:m[1].toUpperCase(),path:m[2],auth:/authRequired/.test(head),perms});
    }
  }
  return out;
}
test('كل مسار كتابة واقف على صلاحية تفصيلية',()=>{
  const missing=scan().filter(r=>r.method!=='GET'&&r.auth&&!r.perms.length
    && !SELF_SERVICE.has(r.path) && !r.path.startsWith(TRADER_PREFIX));
  assert.deepEqual(missing.map(r=>`${r.file} ${r.method} ${r.path}`),[]);
});
test('مسار القوائم /app-lists متاح لأي مستخدم مسجل من غير صلاحية',()=>{
  const rows=scan().filter(r=>r.path==='/app-lists');
  assert.equal(rows.length,1,'لازم مسار واحد بس اسمه /app-lists');
  assert.equal(rows[0].method,'GET');
  assert.ok(rows[0].auth,'لازم تسجيل دخول');
  assert.deepEqual(rows[0].perms,[],'مش المفروض يطلب صلاحية');
});
test('مفاتيح الصلاحيات في الكتالوج فريدة وليها عناوين',()=>{
  const catalog=require('../lib/permissions_catalog');
  const keys=catalog.ITEMS.map(i=>i.key);
  assert.equal(new Set(keys).size,keys.length,'مفتاح مكرر في الكتالوج');
  assert.ok(keys.includes('perm_export_design'));
  assert.ok(keys.includes('perm_workshop_output'));
});
