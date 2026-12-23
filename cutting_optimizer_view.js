(function(root){
  'use strict';
  const num = (v,f=0)=>Number.isFinite(Number(v))?Number(v):f;
  const fmt = (v,d=2)=>num(v).toLocaleString('en-US',{maximumFractionDigits:d});
  const esc = value=>String(value??'').replace(/[&<>"']/g,m=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]));
  const palette = ['#2563eb','#dc2626','#16a34a','#9333ea','#ea580c','#0891b2','#4f46e5','#be123c','#65a30d','#a16207'];

  function colorFor(itemId, items){
    const idx = Math.max(0, items.findIndex(item => item.id === itemId));
    return palette[idx % palette.length];
  }
  function uniqueSorted(values){
    return [...values].sort((a,b)=>a-b).filter((value,index,array)=>index===0||Math.abs(value-array[index-1])>.0001);
  }
  function piecesPhrase(count){
    const value = Math.round(num(count));
    if(value === 1) return 'قطعة واحدة';
    if(value === 2) return 'قطعتين';
    if(value >= 3 && value <= 10) return `${fmt(value,0)} قطع`;
    return `${fmt(value,0)} قطعة`;
  }
  function patternItemCount(pattern, item){
    const single = num(pattern.modes?.[item.id]?.single), pieceBags = num(pattern.modes?.[item.id]?.piece), bits = [];
    if(single) bits.push(`${fmt(single,2)} شنطة حتة واحدة`);
    if(pieceBags) bits.push(`${fmt(pieceBags*2,0)} وجه حتة ف حتة`);
    return bits.join(' + ');
  }

  function getGapRectangles(pattern){
    const sw = num(pattern?.sheet?.width), sh = num(pattern?.sheet?.length);
    const placements = (pattern?.placements||[]).filter(rect=>num(rect.w)>0&&num(rect.h)>0);
    if(!sw||!sh) return [];
    if(Array.isArray(pattern?.free)){
      return pattern.free.map(rect=>({ x:num(rect.x), y:num(rect.y), w:num(rect.w), h:num(rect.h), kind:'free' }))
        .filter(gap=>gap.w>.0001&&gap.h>.0001).sort((a,b)=>b.w*b.h-a.w*a.h);
    }
    const maxRight = Math.min(sw, Math.max(0, ...placements.map(rect=>num(rect.x)+num(rect.w))));
    const maxBottom = Math.min(sh, Math.max(0, ...placements.map(rect=>num(rect.y)+num(rect.h))));
    const gaps = [];
    if(sw-maxRight>.0001) gaps.push({x:maxRight,y:0,w:sw-maxRight,h:sh,kind:'outer'});
    if(sh-maxBottom>.0001&&maxRight>.0001) gaps.push({x:0,y:maxBottom,w:maxRight,h:sh-maxBottom,kind:'outer'});
    return gaps.sort((a,b)=>b.w*b.h-a.w*a.h);
  }

  function cutText(cut){
    const vertical = cut.o === 'v';
    const region = cut.region || {};
    const length = vertical ? num(region.h) : num(region.w);
    const position = num(cut.pos);
    const side = vertical ? `${fmt(position)} سم من الشمال` : `${fmt(position)} سم من أعلى الفرخ`;
    return `${vertical?'قص رأسي (بالطول)':'قص أفقي (بالعرض)'} عند ${side} — طول القص ${fmt(length)} سم`;
  }

  function cutShapes(pattern, sx, sy, scale){
    const cuts = Array.isArray(pattern?.cuts) ? pattern.cuts : [];
    if(!cuts.length) return '';
    return cuts.map(cut=>{
      const region = cut.region || { x:0, y:0, w:num(pattern.sheet.width), h:num(pattern.sheet.length) };
      const vertical = cut.o === 'v';
      const x1 = sx + (vertical ? num(cut.pos) : num(region.x)) * scale;
      const y1 = sy + (vertical ? num(region.y) : num(cut.pos)) * scale;
      const x2 = sx + (vertical ? num(cut.pos) : num(region.x) + num(region.w)) * scale;
      const y2 = sy + (vertical ? num(region.y) + num(region.h) : num(cut.pos)) * scale;
      const bx = x1 + (vertical ? 0 : 12), by = y1 + (vertical ? 12 : 0);
      const label = String(num(cut.seq));
      return `<g><line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="#ffffff" stroke-width="5.5" stroke-linecap="round" opacity=".9"/><line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="#dc2626" stroke-width="2.4" stroke-dasharray="8 5" stroke-linecap="round"/><circle cx="${bx}" cy="${by}" r="9.5" fill="#dc2626" stroke="#ffffff" stroke-width="1.6"/><text x="${bx}" y="${by+3.6}" text-anchor="middle" fill="#ffffff" font-size="10.5" font-weight="900" direction="ltr">${label}</text><title>قص ${label}: ${esc(cutText(cut))}</title></g>`;
    }).join('');
  }

  function patternSvg(pattern, items, gaps = getGapRectangles(pattern)){
    const sw = num(pattern.sheet.width), sh = num(pattern.sheet.length);
    const scale = Math.min(620/sw, 450/sh, 7), sheetW = sw*scale, sheetH = sh*scale;
    const margin = {left:46, top:80, right:82, bottom:62};
    const viewW = margin.left+sheetW+margin.right, viewH = margin.top+sheetH+margin.bottom;
    const sx = margin.left, sy = margin.top;
    const repCount = Math.max(1, Math.round(num(pattern.repetitions))), repText = `×${fmt(repCount,0)}`;
    const repFont = Math.max(20, Math.min(32, sheetW/8)), repW = repText.length*repFont*0.62+26, repH = repFont+16;
    const repX = sx+sheetW-repW, repY = sy-repH-12;
    const repBadge = `<g><rect x="${repX}" y="${repY}" width="${repW}" height="${repH}" rx="11" fill="#facc15" stroke="#111827" stroke-width="2.2"/><text x="${repX+repW/2}" y="${repY+repH/2+repFont*0.35}" text-anchor="middle" fill="#111827" font-size="${repFont}" font-weight="900" direction="ltr">${repText}</text><title>هذا الفرخ يتقص ${fmt(repCount,0)} مرة</title></g>`;
    const gapShapes = gaps.map(gap=>{
      const x = sx+gap.x*scale, y = sy+gap.y*scale, w = gap.w*scale, h = gap.h*scale, label = `${fmt(gap.w)}×${fmt(gap.h)}`;
      let text = '';
      if(w>=62&&h>=32) text = `<text x="${x+w/2}" y="${y+h/2-5}" text-anchor="middle" fill="#475569" font-size="12" font-weight="700">باقي</text><text x="${x+w/2}" y="${y+h/2+12}" text-anchor="middle" fill="#334155" font-size="13" font-weight="800" direction="ltr">${label}</text>`;
      else if(h>=65&&w>=20) text = `<text x="${x+w/2}" y="${y+h/2}" text-anchor="middle" fill="#334155" font-size="12" font-weight="800" direction="ltr" transform="rotate(-90 ${x+w/2} ${y+h/2})">باقي ${label}</text>`;
      else if(w>=34&&h>=18) text = `<text x="${x+w/2}" y="${y+h/2+4}" text-anchor="middle" fill="#334155" font-size="10" font-weight="800" direction="ltr">${label}</text>`;
      return `<g><rect x="${x}" y="${y}" width="${w}" height="${h}" fill="#f1f5f9" stroke="#94a3b8" stroke-width="1" stroke-dasharray="4 3"/><title>باقي ${label} سم</title>${text}</g>`;
    }).join('');
    const pieces = (pattern.placements||[]).map(rect=>{
      const fill = colorFor(rect.itemId, items);
      const x = sx+rect.x*scale, y = sy+rect.y*scale, w = rect.w*scale, h = rect.h*scale;
      const label = String(rect.itemLabel||''), cut = `${fmt(rect.w)}×${fmt(rect.h)}`;
      const font = Math.max(10, Math.min(15, w/7, h/6));
      const extra = !!rect.filler;
      const edgeStyle = 'paint-order:stroke;stroke:#000;stroke-width:2px;stroke-linejoin:round';
      const extraBadge = extra ? `<text x="${x+w/2}" y="${y+h-6}" text-anchor="middle" fill="#052e16" font-size="${Math.max(9,Math.min(12,w/8))}" font-weight="900" style="paint-order:stroke;stroke:#86efac;stroke-width:3px;stroke-linejoin:round">زيادة</text>` : '';
      return `<g><rect x="${x}" y="${y}" width="${w}" height="${h}" fill="${fill}" fill-opacity="${extra?'.55':'.86'}" stroke="#111827" stroke-width="${extra?'2.4':'1.4'}"${extra?' stroke-dasharray="7 4"':''}/>${extra?`<rect x="${x}" y="${y}" width="${w}" height="${h}" fill="url(#czExtraHatch)" opacity=".5"/>`:''}<title>مقاس الشنطة ${esc(label)} — قطعة القص ${cut} سم — ${esc(rect.modeLabel)}${extra?' — زيادة عن المطلوب':''}</title>${w>48?`<text x="${x+w/2}" y="${y+15}" text-anchor="middle" fill="white" font-size="11" font-weight="800" direction="ltr" style="${edgeStyle}">${fmt(rect.w)} سم</text>`:''}${h>52?`<text x="${x+13}" y="${y+h/2}" text-anchor="middle" fill="white" font-size="11" font-weight="800" direction="ltr" transform="rotate(-90 ${x+13} ${y+h/2})" style="${edgeStyle}">${fmt(rect.h)} سم</text>`:''}${w>62&&h>42?`<text x="${x+w/2}" y="${y+h/2-11}" text-anchor="middle" fill="white" font-size="${font}" font-weight="900" direction="ltr" style="${edgeStyle}">قص ${cut}</text><text x="${x+w/2}" y="${y+h/2+8}" text-anchor="middle" fill="white" font-size="${Math.max(10,font-2)}" font-weight="800" direction="ltr" style="${edgeStyle}">${esc(label)}</text><text x="${x+w/2}" y="${y+h/2+25}" text-anchor="middle" fill="white" font-size="10" font-weight="700" style="${edgeStyle}">${esc(rect.modeLabel)}</text>`:''}${extraBadge}</g>`;
    }).join('');
    const bottomY = sy+sheetH+28, rightX = sx+sheetW+29;
    const dimensions = `<g stroke="#ef4444" fill="#ef4444" stroke-width="1"><line x1="${sx}" y1="${bottomY}" x2="${sx+sheetW}" y2="${bottomY}"/><line x1="${sx}" y1="${bottomY-6}" x2="${sx}" y2="${bottomY+6}"/><line x1="${sx+sheetW}" y1="${bottomY-6}" x2="${sx+sheetW}" y2="${bottomY+6}"/><text x="${sx+sheetW/2}" y="${bottomY+18}" text-anchor="middle" stroke="none" font-size="14" font-weight="900" direction="ltr">${fmt(sw)}</text><line x1="${rightX}" y1="${sy}" x2="${rightX}" y2="${sy+sheetH}"/><line x1="${rightX-6}" y1="${sy}" x2="${rightX+6}" y2="${sy}"/><line x1="${rightX-6}" y1="${sy+sheetH}" x2="${rightX+6}" y2="${sy+sheetH}"/><text x="${rightX+20}" y="${sy+sheetH/2}" text-anchor="middle" stroke="none" font-size="14" font-weight="900" direction="ltr" transform="rotate(-90 ${rightX+20} ${sy+sheetH/2})">${fmt(sh)}</text></g>`;
    return `<svg viewBox="0 0 ${viewW} ${viewH}" width="${viewW}" height="${viewH}" role="img" aria-label="مخطط قص فرخ ${sw} في ${sh}"><defs><pattern id="czExtraHatch" width="9" height="9" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><rect width="9" height="9" fill="none"/><line x1="0" y1="0" x2="0" y2="9" stroke="#ffffff" stroke-width="2.4" opacity=".85"/></pattern></defs><rect x="${sx}" y="${sy}" width="${sheetW}" height="${sheetH}" fill="#fff" stroke="#111827" stroke-width="2"/>${gapShapes}${pieces}${dimensions}${repBadge}</svg>`;
  }

  function renderCutList(pattern){
    const cuts = Array.isArray(pattern?.cuts) ? pattern.cuts : [];
    if(!cuts.length) return '';
    return `<div class="cut-list"><div class="cut-list-title">✂️ ترتيب القص — ${fmt(cuts.length,0)} قص</div><ol>${cuts.map(cut=>`<li><span class="cut-kind ${cut.o==='v'?'cut-v':'cut-h'}">${cut.o==='v'?'رأسي':'أفقي'}</span> ${esc(cutText(cut))}<span class="cut-region">على قطعة ${fmt(cut.region?.w)}×${fmt(cut.region?.h)} سم</span></li>`).join('')}</ol></div>`;
  }

  function renderPattern(pattern, items, index, sizeStats = {}){
    const counts = items.filter(item=>num(pattern.bags[item.id])).map(item=>{
      const stat = sizeStats[item.id]||{};
      const perBag = num(stat.bagsPerSheet)>0&&num(stat.bagsPerSheet)<num(stat.piecesPerSheet)?` (= ${fmt(stat.bagsPerSheet,2)} شنطة)`:'';
      if(item.isExtra) return `<div style="margin:3px 0"><b><bdi dir="ltr">${esc(item.label)}</bdi></b> <span class="badge good">زيادة عن المطلوب</span> — <b>${fmt(num(stat.required),0)}</b> شنطة · في الفرخ: <b>${piecesPhrase(stat.piecesPerSheet)}</b></div>`;
      return `<div style="margin:3px 0"><b><bdi dir="ltr">${esc(item.label)}</bdi></b> — المطلوب: <b>${fmt(stat.required,0)}</b> شنطة · في الفرخ: <b>${piecesPhrase(stat.piecesPerSheet)}</b>${perBag} · عدد الفرخ: <b>${fmt(stat.sheetsNeeded,0)}</b></div>`;
    }).join('');
    const gaps = getGapRectangles(pattern);
    const sheetArea = num(pattern.sheet.width)*num(pattern.sheet.length);
    const remainingArea = Math.max(0, sheetArea-num(pattern.usedArea));
    const gapText = gaps.length?gaps.map(gap=>`${fmt(gap.w)}×${fmt(gap.h)}`).join('، '):'لا يوجد فراغ قابل للقياس';
    const cutCount = Array.isArray(pattern.cuts)?pattern.cuts.length:0;
    return `<article class="pattern"><div class="top"><h4>نموذج ${index+1} × ${fmt(pattern.repetitions,0)} فرخ</h4><span class="badge good">استغلال ${fmt(pattern.utilization,2)}%</span></div><div class="note" style="margin-top:5px;line-height:1.9"><div>${counts}</div></div><div class="drawing">${patternSvg(pattern,items,gaps)}</div><div class="draw-caption"><b>الفرخ:</b> <bdi dir="ltr">${fmt(pattern.sheet.width)}×${fmt(pattern.sheet.length)} سم</bdi> — <b>المساحة المستخدمة:</b> ${fmt(pattern.usedArea)} سم² — <b>الباقي:</b> ${fmt(remainingArea)} سم²<br><b>مقاسات الفراغات:</b> <bdi dir="ltr">${esc(gapText)}</bdi><br><b>عدد مرات قص هذا النموذج:</b> ${fmt(pattern.repetitions,0)} مرة · <b>عدد القصات:</b> ${fmt(cutCount,0)} — الترتيب في القائمة اللي تحت الرسمة</div>${renderCutList(pattern)}<div class="legend">${items.filter(item=>num(pattern.bags[item.id])).map(item=>`<span><i class="dot" style="background:${colorFor(item.id,items)}"></i><bdi dir="ltr">${esc(item.label)}</bdi>${item.isExtra?' <b style="color:#86efac">— زيادة</b>':''}</span>`).join('')}${(pattern.placements||[]).some(rect=>rect.filler)?'<span><i class="dot" style="background:repeating-linear-gradient(45deg,#fff,#fff 2px,transparent 2px,transparent 5px);border:1px dashed #111827"></i>خطوط + حدود متقطعة = زيادة عن المطلوب</span>':''}</div></article>`;
  }

  const api = { fmt, esc, colorFor, uniqueSorted, getGapRectangles, piecesPhrase, patternItemCount, patternSvg, renderPattern, renderCutList, cutText };
  if(typeof module === 'object' && module.exports) module.exports = api;
  root.CuttingOptimizerView = api;
  root.patternSvg = patternSvg;
  root.renderPattern = renderPattern;
  root.renderCutList = renderCutList;
  root.getGapRectangles = getGapRectangles;
  root.colorFor = colorFor;
  root.uniqueSorted = uniqueSorted;
  root.piecesPhrase = piecesPhrase;
  root.patternItemCount = patternItemCount;
})(typeof globalThis !== 'undefined' ? globalThis : this);
