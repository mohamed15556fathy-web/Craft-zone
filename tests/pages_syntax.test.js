'use strict';

// ---------------------------------------------------------------------------
// فحص صحة صفحات الويب (v10.10.1)
//
// كل صفحة في النظام فيها سكربت جوه الـ HTML نفسه. لو فيه خطأ صيغة واحد في
// السكربت ده، المتصفح بيوقف السكربت كله: الصفحة بتفتح لكنها فاضية والأرقام
// بتطلع صفر من غير أي رسالة خطأ. ده حصل فعلًا في v10.10 في صفحة مخزن الورق.
//
// الاختبار ده بيمر على كل صفحة ويشيك على السكربتات الداخلية، فأي خطأ صيغة
// بيتقفش قبل ما ينزل، مش بعد ما المستخدم يشوف صفحة فاضية.
// ---------------------------------------------------------------------------

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const root = path.join(__dirname, '..');

function inlineScripts(html) {
  const out = [];
  const re = /<script(?![^>]*\bsrc=)[^>]*>([\s\S]*?)<\/script>/gi;
  let match;
  while ((match = re.exec(html)) !== null) out.push(match[1]);
  return out;
}

const pages = fs
  .readdirSync(root)
  .filter((name) => name.endsWith('.html'))
  .sort();

test('في صفحات html اتلاقت', () => {
  assert.ok(pages.length >= 20, `عدد الصفحات قليل: ${pages.length}`);
});

for (const page of pages) {
  test(`سكربتات ${page} سليمة الصيغة`, () => {
    const html = fs.readFileSync(path.join(root, page), 'utf8');
    const scripts = inlineScripts(html);
    scripts.forEach((code, index) => {
      try {
        new vm.Script(code, { filename: `${page}#script${index}` });
      } catch (error) {
        assert.fail(`${page}: خطأ صيغة في السكربت الداخلي رقم ${index + 1} — ${error.message}`);
      }
    });
  });
}
