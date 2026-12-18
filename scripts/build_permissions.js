// Regenerates the permission catalog block inside users.html from lib/permissions_catalog.js
const fs = require('fs');
const path = require('path');
const root = path.resolve(__dirname, '..');
const catalog = require(root + '/lib/permissions_catalog');

const esc = (v) => String(v).replace(/\\/g, '\\\\').replace(/'/g, "\\'");
const metaLines = catalog.ITEMS.map(
  (i) => `  ${i.key}:{title:'${esc(i.label)}',desc:'${esc(i.desc)}',group:'${i.group}'},`
).join('\n');
const groupLines = catalog.GROUPS.map(
  (g) => `  {id:'${g.id}',title:'${esc(g.title)}',icon:'${esc(g.icon)}',desc:'${esc(g.desc)}'},`
).join('\n');

const block = `/* PERM-CATALOG-START — بيتولد من lib/permissions_catalog.js بسكربت scripts/build_permissions.js. متعدلوش بإيدك. */
const permMeta={
${metaLines}
};
const permGroups=[
${groupLines}
];
/* PERM-CATALOG-END */`;

const file = path.join(root, 'users.html');
let html = fs.readFileSync(file, 'utf8');

const startMark = '/* PERM-CATALOG-START';
const endMark = '/* PERM-CATALOG-END */';
const start = html.indexOf(startMark);
const end = html.indexOf(endMark);

if (start >= 0 && end > start) {
  html = html.slice(0, start) + block + html.slice(end + endMark.length);
} else {
  const a = html.indexOf('const permMeta={');
  const b = html.indexOf('};\nconst permKeys=Object.keys(permMeta);');
  if (a < 0 || b < 0) {
    console.error('could not find the permMeta block');
    process.exit(1);
  }
  html = html.slice(0, a) + block + html.slice(b + 2);
}

fs.writeFileSync(file, html);
console.log('users.html catalog block written:', catalog.ITEMS.length, 'permissions in', catalog.GROUPS.length, 'groups');
