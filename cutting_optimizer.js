(function(root, factory){
  const api = factory();
  if(typeof module === 'object' && module.exports) module.exports = api;
  else root.CuttingOptimizer = api;
})(typeof globalThis !== 'undefined' ? globalThis : this, function(){
  'use strict';

  const EPS = 1e-7;
  const n = (value, fallback = 0) => {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : fallback;
  };
  const round = (value, digits = 4) => {
    const p = 10 ** digits;
    return Math.round((n(value) + Number.EPSILON) * p) / p;
  };
  const area = rect => n(rect?.w) * n(rect?.h);
  const overlaps = (a, b) => !(b.x >= a.x + a.w - EPS || b.x + b.w <= a.x + EPS || b.y >= a.y + a.h - EPS || b.y + b.h <= a.y + EPS);
  const contains = (outer, inner) => inner.x >= outer.x - EPS && inner.y >= outer.y - EPS && inner.x + inner.w <= outer.x + outer.w + EPS && inner.y + inner.h <= outer.y + outer.h + EPS;

  function normalizeMode(value){
    const mode = String(value || 'auto').trim();
    if(['single', 'singlePiece', 'single-piece'].includes(mode)) return 'single';
    if(['piece', 'pieceByPiece', 'piece-by-piece'].includes(mode)) return 'piece';
    return 'auto';
  }

  function normalizeItems(items){
    return (Array.isArray(items) ? items : []).map((item, index) => ({
      id: String(item.id ?? `item-${index + 1}`),
      label: String(item.label || `${n(item.length)}×${n(item.width)}×${n(item.gusset)}`),
      length: Math.max(0, n(item.length)),
      width: Math.max(0, n(item.width)),
      gusset: Math.max(0, n(item.gusset)),
      qty: Math.max(0, Math.ceil(n(item.qty))),
      mode: normalizeMode(item.mode)
    })).filter(item => item.length > 0 && item.width > 0 && item.qty > 0);
  }

  function cutDimensions(item, mode){
    const cleanMode = normalizeMode(mode) === 'auto' ? 'single' : normalizeMode(mode);
    const h = n(item.length) + (n(item.gusset) / 2) + 2;
    if(cleanMode === 'piece'){
      return { mode:'piece', modeLabel:'حتة ف حتة', w:n(item.width) + n(item.gusset) + 2, h, piecesPerBag:2 };
    }
    return { mode:'single', modeLabel:'حتة واحدة', w:(2 * n(item.width)) + (2 * n(item.gusset)) + 2, h, piecesPerBag:1 };
  }

  function allowedModes(item, globalMode = 'auto'){
    const own = normalizeMode(item.mode);
    if(own !== 'auto') return [own];
    const global = normalizeMode(globalMode);
    return global === 'auto' ? ['single', 'piece'] : [global];
  }

  // ---------------------------------------------------------------------------
  // قص قيليوتين: كل قص خط مستقيم من حرف القطعة لحرفها. لا توجد قطعة تتقاطع مع خط قص.
  // الفراغات (free rectangles) هنا لا تُقسم إلا بقص كامل: رأسي بطول الفراغ كله
  // ثم أفقي بعرض الجزء المتبقي، أو العكس. كده كل توزيع ناتج قابل للقص بالمقص.
  // ---------------------------------------------------------------------------

  function splitFreeRect(free, pw, ph, splitMode){
    const x0 = free.x, y0 = free.y, fw = free.w, fh = free.h;
    const rightW = fw - pw, bottomH = fh - ph;
    const cuts = [], remainders = [];
    if(rightW <= EPS && bottomH <= EPS) return { cuts, remainders };
    if(rightW <= EPS){
      cuts.push({ o:'h', pos:y0 + ph, region:{ x:x0, y:y0, w:fw, h:fh } });
      remainders.push({ x:x0, y:y0 + ph, w:fw, h:bottomH });
      return { cuts, remainders };
    }
    if(bottomH <= EPS){
      cuts.push({ o:'v', pos:x0 + pw, region:{ x:x0, y:y0, w:fw, h:fh } });
      remainders.push({ x:x0 + pw, y:y0, w:rightW, h:fh });
      return { cuts, remainders };
    }
    let verticalFirst;
    if(splitMode === 'longerLeftover') verticalFirst = rightW > bottomH;
    else if(splitMode === 'proportional') verticalFirst = (rightW / fw) <= (bottomH / fh);
    else verticalFirst = rightW <= bottomH;
    if(verticalFirst){
      // قص رأسي على طول الفراغ، ثم قص أفقي في الجزء اللي فيه القطعة.
      cuts.push({ o:'v', pos:x0 + pw, region:{ x:x0, y:y0, w:fw, h:fh } });
      remainders.push({ x:x0 + pw, y:y0, w:rightW, h:fh });
      cuts.push({ o:'h', pos:y0 + ph, region:{ x:x0, y:y0, w:pw, h:fh } });
      remainders.push({ x:x0, y:y0 + ph, w:pw, h:bottomH });
    }else{
      // قص أفقي على عرض الفراغ، ثم قص رأسي في الشريط اللي فيه القطعة.
      cuts.push({ o:'h', pos:y0 + ph, region:{ x:x0, y:y0, w:fw, h:fh } });
      remainders.push({ x:x0, y:y0 + ph, w:fw, h:bottomH });
      cuts.push({ o:'v', pos:x0 + pw, region:{ x:x0, y:y0, w:fw, h:ph } });
      remainders.push({ x:x0 + pw, y:y0, w:rightW, h:ph });
    }
    return { cuts, remainders };
  }

  function placementCandidates(state, pw, ph, allowRotation = true){
    const out = [];
    state.free.forEach((free, freeIndex) => {
      const orientations = [{ w:pw, h:ph, rotated:false }];
      if(allowRotation && Math.abs(pw - ph) > EPS) orientations.push({ w:ph, h:pw, rotated:true });
      for(const orient of orientations){
        if(orient.w > free.w + EPS || orient.h > free.h + EPS) continue;
        const leftover = (free.w * free.h) - (orient.w * orient.h);
        const rightW = free.w - orient.w, bottomH = free.h - orient.h;
        out.push({
          freeIndex, x:free.x, y:free.y, w:orient.w, h:orient.h, rotated:orient.rotated,
          score:leftover, maxSide:Math.max(rightW, bottomH), minSide:Math.min(rightW, bottomH)
        });
      }
    });
    out.sort((a, b) => a.score - b.score || a.maxSide - b.maxSide || a.minSide - b.minSide || a.y - b.y || a.x - b.x);
    return out;
  }

  function placePiece(state, candidate, meta, splitMode){
    const free = state.free[candidate.freeIndex];
    const split = splitFreeRect(free, candidate.w, candidate.h, splitMode);
    state.free.splice(candidate.freeIndex, 1, ...split.remainders.map(rect => ({ ...rect })));
    for(const cut of split.cuts) state.cuts.push({ ...cut, region:{ ...cut.region } });
    const placed = { x:candidate.x, y:candidate.y, w:candidate.w, h:candidate.h, rotated:candidate.rotated, ...meta };
    state.placements.push(placed);
    return placed;
  }

  // ترتيب القص: القص الأعلى في الشجرة أولًا (المساحة الأكبر)، لأن أي قص فرعي
  // مساحته أصغر من مساحة القص اللي أنتج القطعة اللي هو جواها.
  function orderCuts(cuts){
    return cuts.map((cut, index) => ({ cut, index }))
      .sort((a, b) => (Number(!!a.cut.filler) - Number(!!b.cut.filler)) || (area(b.cut.region) - area(a.cut.region)) || (a.index - b.index))
      .map((entry, i) => ({ ...entry.cut, seq:i + 1 }));
  }

  function freeAfterPlacement(state, cand, splitMode){
    const free = state.free.slice();
    const used = free[cand.freeIndex];
    if(!used) return free;
    const split = splitFreeRect(used, cand.w, cand.h, splitMode);
    free.splice(cand.freeIndex, 1, ...split.remainders);
    return free;
  }

  // أفضل مساحة قطعة واحدة يمكن وضعها بعد القص ده — نظرة خطوة واحدة للأمام.
  function bestNextArea(freeRects, items, bags, remainingMap, options){
    let best = 0;
    for(const item of items){
      const remaining = Math.max(0, n(remainingMap?.[item.id], item.qty) - bags[item.id]);
      if(remaining < 0.5 - EPS) continue;
      for(const mode of allowedModes(item, options.globalMode)){
        const cut = cutDimensions(item, mode);
        const bagYield = cut.mode === 'piece' ? 0.5 : 1;
        if(remaining + EPS < bagYield) continue;
        const pieceArea = cut.w * cut.h;
        if(pieceArea <= best) continue;
        const rotate = options.allowRotation !== false;
        for(const free of freeRects){
          if((cut.w <= free.w + EPS && cut.h <= free.h + EPS) || (rotate && cut.h <= free.w + EPS && cut.w <= free.h + EPS)){ best = pieceArea; break; }
        }
      }
    }
    return best;
  }

  function chooseAction(actions, strategy, sheetArea){
    if(!actions.length) return null;
    const sorted = [...actions].sort((a, b) => {
      if(strategy === 'lookahead') return (b.total / b.bagYield) - (a.total / a.bagYield) || b.bagArea - a.bagArea || a.cand.score - b.cand.score;
      if(strategy === 'largest') return b.bagArea - a.bagArea || b.total - a.total || a.cand.score - b.cand.score || b.remaining - a.remaining;
      if(strategy === 'smallest') return a.bagArea - b.bagArea || a.cand.score - b.cand.score || b.remaining - a.remaining;
      if(strategy === 'demand') return b.remaining - a.remaining || b.bagArea - a.bagArea || a.cand.score - b.cand.score;
      if(strategy === 'tallest') return b.cut.h - a.cut.h || b.bagArea - a.bagArea || a.cand.score - b.cand.score;
      if(strategy === 'widest') return b.cut.w - a.cut.w || b.bagArea - a.bagArea || a.cand.score - b.cand.score;
      if(strategy === 'single-first') return Number(b.mode === 'single') - Number(a.mode === 'single') || b.bagArea - a.bagArea || a.cand.score - b.cand.score;
      if(strategy === 'piece-first') return Number(b.mode === 'piece') - Number(a.mode === 'piece') || b.bagArea - a.bagArea || a.cand.score - b.cand.score;
      if(strategy === 'tight') return (a.cand.score / a.bagYield) - (b.cand.score / b.bagYield) || b.bagArea - a.bagArea || b.remaining - a.remaining;
      const fitA = (a.cand.score / a.bagYield) / Math.max(sheetArea, 1);
      const fitB = (b.cand.score / b.bagYield) / Math.max(sheetArea, 1);
      return fitA - fitB || b.total - a.total || b.bagArea - a.bagArea || b.remaining - a.remaining;
    });
    return sorted[0];
  }

  function buildPatternOnce(sheet, rawItems, remainingMap, options = {}, strategy = 'fit', splitMode = 'shorterLeftover'){
    const items = normalizeItems(rawItems);
    const sheetW = Math.max(0, n(sheet.width));
    const sheetH = Math.max(0, n(sheet.length));
    if(sheetW <= 0 || sheetH <= 0) return null;
    const state = { free:[{ x:0, y:0, w:sheetW, h:sheetH }], placements:[], cuts:[] };
    const bags = Object.fromEntries(items.map(item => [item.id, 0]));
    const modes = {};
    const sheetArea = sheetW * sheetH;
    let guard = 0;
    while(guard++ < 5000){
      const actions = [];
      for(const item of items){
        const remaining = Math.max(0, n(remainingMap?.[item.id], item.qty) - bags[item.id]);
        if(remaining < 0.5 - EPS) continue;
        for(const mode of allowedModes(item, options.globalMode)){
          const cut = cutDimensions(item, mode);
          const bagYield = cut.mode === 'piece' ? 0.5 : 1;
          if(remaining + EPS < bagYield) continue;
          const candidates = placementCandidates(state, cut.w, cut.h, options.allowRotation !== false);
          if(!candidates.length) continue;
          const limit = Math.max(1, Math.min(3, n(options.candidateLimit, 3)));
          for(const cand of candidates.slice(0, limit)){
            const total = options.lookahead === false ? (cut.w * cut.h) : (cut.w * cut.h) + bestNextArea(freeAfterPlacement(state, cand, splitMode), items, bags, remainingMap, options);
            actions.push({ item, mode, cut, bagYield, remaining, cand, groupArea:cut.w * cut.h, bagArea:(cut.w * cut.h) / bagYield, total });
          }
        }
      }
      const action = chooseAction(actions, strategy, sheetArea);
      if(!action) break;
      const bagIndex = Math.floor(bags[action.item.id]) + 1;
      const pieceIndex = action.mode === 'piece' && Math.abs(bags[action.item.id] % 1) > 0.25 ? 2 : 1;
      placePiece(state, action.cand, {
        itemId:action.item.id, itemLabel:action.item.label, mode:action.mode, modeLabel:action.cut.modeLabel,
        bagIndex, pieceIndex
      }, splitMode);
      bags[action.item.id] += action.bagYield;
      modes[action.item.id] ||= {};
      modes[action.item.id][action.mode] = n(modes[action.item.id][action.mode]) + action.bagYield;
    }
    const usedArea = state.placements.reduce((sum, rect) => sum + area(rect), 0);
    if(usedArea <= EPS) return null;
    return {
      sheet:{ width:sheetW, length:sheetH },
      bags, modes, placements:state.placements,
      cuts:orderCuts(state.cuts),
      free:state.free.map(rect => ({ ...rect })),
      usedArea:round(usedArea, 6), wasteArea:round(sheetArea - usedArea, 6), utilization:round((usedArea / sheetArea) * 100, 4)
    };
  }

  // قص على شكل شرائح: الفرخ يتقسم شرائح بعرض ثابت (قص كامل)، وكل شريحة تتقسم قطع
  // بقصات كاملة في الاتجاه التاني. ده أقرب شكل لطريقة الشغل على المقص، وبنختار
  // تسلسل الشرائح اللي بياخد أكبر مساحة من الفرخ (DP على مواضع القص).
  function buildStripPatternOnce(sheet, rawItems, remainingMap, options = {}, orientation = 'v'){
    const items = normalizeItems(rawItems).filter(item => n(remainingMap?.[item.id], item.qty) >= 0.5);
    const sheetW = Math.max(0, n(sheet.width)), sheetH = Math.max(0, n(sheet.length));
    if(!items.length || sheetW <= 0 || sheetH <= 0) return null;
    const allowRotate = options.allowRotation !== false;
    const spanTotal = orientation === 'v' ? sheetW : sheetH;
    const capacity = orientation === 'v' ? sheetH : sheetW;

    // تعبئة شريحة بعرض tw بقطع فوق بعضها (بدون حد للكمية — الحد بيتطبق عند التنفيذ)
    function fillStrip(tw){
      const list = [];
      let used = 0, guard = 0;
      while(guard++ < 200){
        let best = null;
        for(const item of items){
          for(const mode of allowedModes(item, options.globalMode)){
            const cut = cutDimensions(item, mode);
            const bagYield = cut.mode === 'piece' ? 0.5 : 1;
            const orients = [{ w:cut.w, h:cut.h, rotated:false }];
            if(allowRotate && Math.abs(cut.w - cut.h) > EPS) orients.push({ w:cut.h, h:cut.w, rotated:true });
            for(const o of orients){
              const along = orientation === 'v' ? o.w : o.h;
              const across = orientation === 'v' ? o.h : o.w;
              if(along > tw + EPS) continue;
              if(across > capacity - used + EPS) continue;
              const area = o.w * o.h;
              const score = (area / bagYield) * (along / Math.max(tw, EPS));
              if(!best || score > best.score + EPS || (Math.abs(score - best.score) < EPS && across > best.across)) best = { item, mode, cut, bagYield, o, along, across, score, area };
            }
          }
        }
        if(!best) break;
        list.push(best);
        used += best.across;
      }
      const area = list.reduce((sum, entry) => sum + entry.area, 0);
      return { tw, list, area, used };
    }

    const seen = new Set();
    const anchors = [];
    for(const item of items){
      for(const mode of allowedModes(item, options.globalMode)){
        const cut = cutDimensions(item, mode);
        const orients = [{ w:cut.w, h:cut.h }, { w:cut.h, h:cut.w }];
        for(const o of orients){
          const tw = orientation === 'v' ? o.w : o.h;
          if(tw > spanTotal + EPS) continue;
          const key = round(tw, 3);
          if(seen.has(key)) continue;
          seen.add(key);
          const fill = fillStrip(tw);
          if(fill.list.length) anchors.push(fill);
        }
      }
    }
    if(!anchors.length) return null;
    anchors.sort((a, b) => b.area - a.area || b.tw - a.tw);
    const usableAnchors = anchors.slice(0, 12);

    // DP: أفضل مساحة من الموضع pos لحد آخر الفرخ
    const memo = new Map();
    function best(pos){
      const key = round(pos, 3);
      if(memo.has(key)) return memo.get(key);
      const span = spanTotal - pos;
      let value = 0, choice = null;
      for(const anchor of usableAnchors){
        if(anchor.tw > span + EPS) continue;
        const sub = best(pos + anchor.tw);
        const candidate = anchor.area + sub.value;
        if(candidate > value + EPS){ value = candidate; choice = { anchor, sub }; }
      }
      const result = { value, choice };
      memo.set(key, result);
      return result;
    }
    const plan = best(0);
    if(!plan.value) return null;

    const placements = [], cuts = [];
    const bags = Object.fromEntries(items.map(item => [item.id, 0]));
    const modes = {};
    const remainingOf = item => Math.max(0, n(remainingMap?.[item.id], item.qty) - n(bags[item.id]));
    let pos = 0, node = plan, guard = 0;
    while(node.choice && guard++ < 200){
      const anchor = node.choice.anchor;
      const span = spanTotal - pos;
      if(anchor.tw < span - EPS){
        cuts.push({ o: orientation === 'v' ? 'v' : 'h', pos: pos + anchor.tw, region: orientation === 'v' ? { x:pos, y:0, w:span, h:sheetH } : { x:0, y:pos, w:sheetW, h:span } });
      }
      let across = 0;
      for(const entry of anchor.list){
        if(remainingOf(entry.item) + EPS < entry.bagYield) continue;
        const w = entry.o.w, h = entry.o.h;
        const along = orientation === 'v' ? w : h;
        const thick = orientation === 'v' ? h : w;
        const x = orientation === 'v' ? pos : across;
        const y = orientation === 'v' ? across : pos;
        placements.push({ x, y, w, h, rotated:entry.o.rotated, itemId:entry.item.id, itemLabel:entry.item.label, mode:entry.mode, modeLabel:entry.cut.modeLabel, bagIndex:Math.floor(n(bags[entry.item.id])) + 1, pieceIndex:1 });
        // لو القطعة أضيق من الشريحة، نقص الجنب الزايد الأول (قص كامل على الشريحة)
        if(along < anchor.tw - EPS){
          cuts.push(orientation === 'v'
            ? { o:'v', pos:pos + along, region:{ x:pos, y:across, w:anchor.tw, h:capacity - across } }
            : { o:'h', pos:pos + along, region:{ x:across, y:pos, w:capacity - across, h:anchor.tw } });
        }
        // ثم نقص القطعة نفسها من باقي الشريحة
        if(across + thick < capacity - EPS){
          cuts.push(orientation === 'v'
            ? { o:'h', pos:across + thick, region:{ x:pos, y:across, w:along, h:capacity - across } }
            : { o:'v', pos:across + thick, region:{ x:across, y:pos, w:capacity - across, h:along } });
        }
        across += thick;
        bags[entry.item.id] = n(bags[entry.item.id]) + entry.bagYield;
        modes[entry.item.id] ||= {};
        modes[entry.item.id][entry.mode] = n(modes[entry.item.id][entry.mode]) + entry.bagYield;
      }
      pos += anchor.tw;
      node = node.choice.sub;
    }
    const usedArea = placements.reduce((sum, rect) => sum + area(rect), 0);
    if(usedArea <= EPS) return null;
    const sheetArea = sheetW * sheetH;
    const leftoverSpan = Math.max(0, spanTotal - pos);
    const free = leftoverSpan > 0.5
      ? [orientation === 'v' ? { x:pos, y:0, w:leftoverSpan, h:sheetH } : { x:0, y:pos, w:sheetW, h:leftoverSpan }]
      : [];
    return {
      sheet:{ width:sheetW, length:sheetH },
      bags, modes, placements,
      cuts:orderCuts(cuts),
      free,
      usedArea:round(usedArea, 6), wasteArea:round(sheetArea - usedArea, 6), utilization:round((usedArea / sheetArea) * 100, 4)
    };
  }

  function buildBestPattern(sheet, items, remainingMap, options = {}){
    const strategies = options.strategies || ['lookahead','fit','largest','demand','tallest','widest','tight','single-first','piece-first','smallest'];
    const splitModes = options.splitModes || ['shorterLeftover','longerLeftover'];
    const patterns = [];
    for(const splitMode of splitModes){
      for(const strategy of strategies){
        const pattern = buildPatternOnce(sheet, items, remainingMap, options, strategy, splitMode);
        if(pattern) patterns.push(pattern);
      }
    }
    if(options.strips !== false){
      for(const orientation of ['v','h']){
        const pattern = buildStripPatternOnce(sheet, items, remainingMap, options, orientation);
        if(pattern) patterns.push(pattern);
      }
    }
    patterns.sort((a, b) => b.usedArea - a.usedArea || sumValues(b.bags) - sumValues(a.bags) || a.placements.length - b.placements.length);
    return patterns[0] || null;
  }

  function sumValues(object){ return Object.values(object || {}).reduce((sum, value) => sum + n(value), 0); }

  function planSheetOnce(rawSheet, rawItems, options = {}){
    const items = normalizeItems(rawItems);
    const sheet = {
      id:rawSheet?.id ?? null,
      label:String(rawSheet?.label || `${n(rawSheet?.length)}×${n(rawSheet?.width)}`),
      length:Math.max(0, n(rawSheet?.length)), width:Math.max(0, n(rawSheet?.width)),
      grammage:Math.max(0, n(rawSheet?.grammage, options.grammage)),
      priceKg:Math.max(0, n(rawSheet?.priceKg ?? rawSheet?.buy_price_kg, options.priceKg)),
      availableSheets:Math.max(0, Math.floor(n(rawSheet?.availableSheets ?? rawSheet?.total_sheets, Number.MAX_SAFE_INTEGER))),
      source:String(rawSheet?.source || options.source || 'manual')
    };
    const result = { sheet, items, patterns:[], completed:{}, remaining:{}, perItem:{}, totalSheets:0, totalKg:0, totalCost:0, usedArea:0, wasteArea:0, wastePercent:0, wasteKg:0, wasteCost:0, utilization:0, complete:false };
    if(!items.length || sheet.length <= 0 || sheet.width <= 0 || sheet.availableSheets <= 0) return result;
    const remaining = Object.fromEntries(items.map(item => [item.id, item.qty]));
    const completed = Object.fromEntries(items.map(item => [item.id, 0]));
    let sheetsLeft = sheet.availableSheets;
    let guard = 0;
    while(items.some(item => remaining[item.id] > 0) && sheetsLeft > 0 && guard++ < 1000){
      const pattern = buildBestPattern(sheet, items, remaining, options);
      if(!pattern) break;
      const usedItems = items.filter(item => n(pattern.bags[item.id]) > 0);
      if(!usedItems.length) break;
      let repetitions = Math.min(sheetsLeft, ...usedItems.map(item => Math.floor((remaining[item.id] + EPS) / n(pattern.bags[item.id]))));
      if(!Number.isFinite(repetitions) || repetitions < 1) repetitions = 1;
      pattern.repetitions = repetitions;
      pattern.patternNumber = result.patterns.length + 1;
      result.patterns.push(pattern);
      for(const item of usedItems){
        const made = Math.min(remaining[item.id], n(pattern.bags[item.id]) * repetitions);
        remaining[item.id] -= made;
        completed[item.id] += made;
      }
      sheetsLeft -= repetitions;
    }
    const sheetArea = sheet.length * sheet.width;
    const sheetWeightKg = sheetArea * sheet.grammage / 10000000;
    result.totalSheets = result.patterns.reduce((sum, pattern) => sum + pattern.repetitions, 0);
    result.usedArea = result.patterns.reduce((sum, pattern) => sum + pattern.usedArea * pattern.repetitions, 0);
    result.wasteArea = Math.max(0, result.totalSheets * sheetArea - result.usedArea);
    result.totalKg = result.totalSheets * sheetWeightKg;
    result.totalCost = result.totalKg * sheet.priceKg;
    result.wastePercent = result.totalSheets ? (result.wasteArea / (result.totalSheets * sheetArea)) * 100 : 0;
    result.utilization = 100 - result.wastePercent;
    result.wasteKg = result.wasteArea * sheet.grammage / 10000000;
    result.wasteCost = result.wasteKg * sheet.priceKg;
    result.completed = completed;
    result.remaining = remaining;
    result.complete = items.every(item => remaining[item.id] <= 0);

    const itemUsedArea = Object.fromEntries(items.map(item => [item.id, 0]));
    const modeCounts = Object.fromEntries(items.map(item => [item.id, { single:0, piece:0 }]));
    for(const pattern of result.patterns){
      for(const placement of pattern.placements) itemUsedArea[placement.itemId] = n(itemUsedArea[placement.itemId]) + area(placement) * pattern.repetitions;
      for(const item of items){
        modeCounts[item.id].single += n(pattern.modes?.[item.id]?.single) * pattern.repetitions;
        modeCounts[item.id].piece += n(pattern.modes?.[item.id]?.piece) * pattern.repetitions;
      }
    }
    for(const item of items){
      const used = itemUsedArea[item.id];
      const actualCost = result.usedArea > 0 ? result.totalCost * used / result.usedArea : 0;
      const theoreticalCost = used * sheet.grammage / 10000000 * sheet.priceKg;
      result.perItem[item.id] = {
        id:item.id, label:item.label, requested:item.qty, completed:completed[item.id], remaining:remaining[item.id],
        usedArea:round(used, 6), theoreticalCost:round(theoreticalCost, 4), actualCost:round(actualCost, 4),
        paperCostPerBag:completed[item.id] > 0 ? round(actualCost / completed[item.id], 4) : 0,
        theoreticalCostPerBag:completed[item.id] > 0 ? round(theoreticalCost / completed[item.id], 4) : 0,
        modeCounts:modeCounts[item.id]
      };
    }
    ['totalKg','totalCost','usedArea','wasteArea','wastePercent','wasteKg','wasteCost','utilization'].forEach(key => { result[key] = round(result[key], 4); });
    return result;
  }

  // بنجرب الخطة بطريقتين (شرائح ومع شرائح مقفولة) وناخد الأقل أفرخ.
  function planSheet(rawSheet, rawItems, options = {}){
    if(options.variants === false) return planSheetOnce(rawSheet, rawItems, options);
    const variants = [
      { ...options, strips:options.strips !== false },
      { ...options, strips:false }
    ];
    let best = null;
    for(const variant of variants){
      const plan = planSheetOnce(rawSheet, rawItems, variant);
      if(!best) { best = plan; continue; }
      if(plan.complete !== best.complete){ if(plan.complete) best = plan; continue; }
      if(plan.totalSheets < best.totalSheets - 1e-9) best = plan;
      else if(Math.abs(plan.totalSheets - best.totalSheets) < 1e-9 && plan.totalCost < best.totalCost) best = plan;
    }
    return best;
  }

  function ceilStep(value, step){ return Math.ceil(n(value) / Math.max(n(step, 1), EPS)) * Math.max(n(step, 1), EPS); }

  function generateCandidateSheets(rawItems, settings = {}){
    const items = normalizeItems(rawItems);
    const minSide = Math.max(20, n(settings.minSide, 50));
    const maxSide = Math.max(minSide, n(settings.maxSide, 160));
    const step = Math.max(1, n(settings.step, 5));
    const dimensions = [];
    for(const item of items){
      for(const mode of allowedModes(item, settings.globalMode)){
        const cut = cutDimensions(item, mode);
        dimensions.push([cut.w, cut.h]);
        if(settings.allowRotation !== false) dimensions.push([cut.h, cut.w]);
      }
    }
    const candidates = new Map();
    const add = (length, width, source = 'smart') => {
      length = ceilStep(length, step); width = ceilStep(width, step);
      if(length < minSide || width < minSide || length > maxSide || width > maxSide) return;
      const a = Math.max(length, width), b = Math.min(length, width);
      candidates.set(`${round(a,2)}|${round(b,2)}`, { length:a, width:b, source });
    };
    [[50,70],[64,90],[68,100],[68,115],[70,100],[80,120],[85,120],[86,100],[90,120],[100,100],[100,140],[120,160]].forEach(size => add(size[1], size[0], 'standard'));
    for(const [w,h] of dimensions){
      for(let x = 1; x <= 4; x++) for(let y = 1; y <= 4; y++) add(h * y, w * x);
    }
    for(let i = 0; i < dimensions.length; i++){
      for(let j = i; j < Math.min(dimensions.length, i + 12); j++){
        const [w1,h1] = dimensions[i], [w2,h2] = dimensions[j];
        add(Math.max(h1,h2), w1 + w2);
        add(h1 + h2, Math.max(w1,w2));
        add(Math.max(h1,w2), w1 + h2);
      }
    }
    return [...candidates.values()].slice(0, Math.max(20, n(settings.maxCandidates, 260)));
  }

  function planScore(plan, requestedTotal){
    const completedTotal = sumValues(plan.completed);
    const completionRatio = requestedTotal > 0 ? completedTotal / requestedTotal : 0;
    return completionRatio * 1000000 + n(plan.utilization) * 1000 - n(plan.totalSheets) * 0.01 - n(plan.totalCost) * 0.000001;
  }

  function suggestSheets(rawItems, settings = {}){
    const items = normalizeItems(rawItems);
    const requestedTotal = items.reduce((sum, item) => sum + item.qty, 0);
    const candidates = generateCandidateSheets(items, settings);
    const fast = { ...settings, strategies:['fit','largest','demand'], splitModes:['shorterLeftover'] };
    const pre = candidates.map(sheet => {
      const pattern = buildBestPattern(sheet, items, Object.fromEntries(items.map(item => [item.id, item.qty])), fast);
      return { sheet, utilization:n(pattern?.utilization), bags:sumValues(pattern?.bags) };
    }).filter(row => row.bags > 0).sort((a,b) => b.utilization - a.utilization || b.bags - a.bags).slice(0, Math.max(8, n(settings.fullPlanCandidates, 28)));
    const plans = pre.map(row => planSheet({
      ...row.sheet,
      grammage:n(settings.grammage), priceKg:n(settings.priceKg),
      availableSheets:Number.MAX_SAFE_INTEGER, source:'smart'
    }, items, { ...settings, variants:false, strategies:['lookahead','fit','largest','demand'], splitModes:['shorterLeftover'] }));
    plans.sort((a,b) => planScore(b, requestedTotal) - planScore(a, requestedTotal));
    return plans.slice(0, Math.max(1, n(settings.limit, 3)));
  }

  function stateFromPattern(pattern){
    const sheetW = n(pattern?.sheet?.width), sheetH = n(pattern?.sheet?.length);
    if(Array.isArray(pattern?.free)) return {
      free:pattern.free.map(rect => ({ ...rect })),
      placements:(pattern.placements || []).map(rect => ({ ...rect })),
      cuts:(pattern.cuts || []).map(cut => ({ ...cut }))
    };
    // إعادة بناء الفراغات من القطع المرتبة: كل قطعة تُحسب بقص كامل على الفراغ اللي فيه.
    const state = { free:[{ x:0, y:0, w:sheetW, h:sheetH }], placements:[], cuts:[] };
    for(const raw of (pattern?.placements || [])){
      const placed = { ...raw, x:n(raw.x), y:n(raw.y), w:n(raw.w), h:n(raw.h) };
      const index = state.free.findIndex(free => Math.abs(free.x - placed.x) < 1e-4 && Math.abs(free.y - placed.y) < 1e-4 && placed.w <= free.w + EPS && placed.h <= free.h + EPS);
      if(index >= 0){
        const split = splitFreeRect(state.free[index], placed.w, placed.h, 'shorterLeftover');
        state.free.splice(index, 1, ...split.remainders);
      }
      state.placements.push(placed);
    }
    return state;
  }

  function fillPatternOnce(pattern, rawFillers, options = {}, strategy = 'fit', splitMode = 'shorterLeftover'){
    const fillers = normalizeItems((rawFillers || []).map(item => ({ ...item, qty:Math.max(1, n(item.qty, Number.MAX_SAFE_INTEGER)) })));
    const state = stateFromPattern(pattern);
    const baseCutCount = state.cuts.length;
    const fillerBags = Object.fromEntries(fillers.map(item => [item.id, 0]));
    const fillerModes = Object.fromEntries(fillers.map(item => [item.id, { single:0, piece:0 }]));
    const sheetArea = n(pattern?.sheet?.width) * n(pattern?.sheet?.length);
    let guard = 0;
    while(guard++ < 10000){
      const actions = [];
      for(const item of fillers){
        const maximum = Math.max(1, n(item.qty, Number.MAX_SAFE_INTEGER));
        if(fillerBags[item.id] >= maximum) continue;
        for(const mode of allowedModes(item, options.globalMode)){
          const cut = cutDimensions(item, mode);
          const bagYield = cut.mode === 'piece' ? 0.5 : 1;
          const candidates = placementCandidates(state, cut.w, cut.h, options.allowRotation !== false);
          if(!candidates.length) continue;
          const cand = candidates[0];
          const total = options.lookahead === false ? (cut.w * cut.h) : (cut.w * cut.h) + bestNextArea(freeAfterPlacement(state, cand, splitMode), fillers, fillerBags, null, options);
          actions.push({ item, mode, cut, bagYield, remaining:maximum - fillerBags[item.id], cand, groupArea:cut.w * cut.h, bagArea:(cut.w * cut.h) / bagYield, total });
        }
      }
      const action = chooseAction(actions, strategy, sheetArea);
      if(!action) break;
      const bagIndex = Math.floor(fillerBags[action.item.id]) + 1;
      placePiece(state, action.cand, {
        itemId:action.item.id, itemLabel:action.item.label, mode:action.mode, modeLabel:action.cut.modeLabel,
        bagIndex, pieceIndex:1, filler:true
      }, splitMode);
      fillerBags[action.item.id] += action.bagYield;
      fillerModes[action.item.id][action.mode] += action.bagYield;
    }
    const addedArea = state.placements.filter(rect => rect.filler).reduce((sum, rect) => sum + area(rect), 0);
    for(let cutIndex = baseCutCount; cutIndex < state.cuts.length; cutIndex++) state.cuts[cutIndex].filler = true;
    const usedArea = n(pattern?.usedArea) + addedArea;
    const bags = { ...(pattern?.bags || {}) };
    const modes = JSON.parse(JSON.stringify(pattern?.modes || {}));
    for(const item of fillers){
      bags[item.id] = n(bags[item.id]) + n(fillerBags[item.id]);
      modes[item.id] ||= { single:0, piece:0 };
      modes[item.id].single = n(modes[item.id].single) + n(fillerModes[item.id].single);
      modes[item.id].piece = n(modes[item.id].piece) + n(fillerModes[item.id].piece);
    }
    return {
      ...pattern,
      placements:state.placements,
      cuts:orderCuts(state.cuts || []),
      free:state.free.map(rect => ({ ...rect })),
      bags, modes, fillerBags, fillerModes,
      addedArea:round(addedArea, 6), usedArea:round(usedArea, 6),
      wasteArea:round(Math.max(0, sheetArea - usedArea), 6),
      utilization:sheetArea > 0 ? round((usedArea / sheetArea) * 100, 4) : 0
    };
  }

  function fillPatternGaps(pattern, rawFillers, options = {}){
    const strategies = options.strategies || ['lookahead','fit','largest','demand','tallest','single-first','piece-first','smallest'];
    const splitModes = options.splitModes || ['shorterLeftover','longerLeftover'];
    const choices = [];
    for(const splitMode of splitModes){
      for(const strategy of strategies) choices.push(fillPatternOnce(pattern, rawFillers, options, strategy, splitMode));
    }
    choices.sort((a,b) => b.addedArea - a.addedArea || sumValues(b.fillerBags) - sumValues(a.fillerBags));
    const best = choices[0] || { ...pattern, fillerBags:{}, fillerModes:{}, addedArea:0 };
    const repetitions = Math.max(1, n(pattern?.repetitions, 1));
    // لا نعرض أو نطبق نصف شنطة: لو تكرار النموذج ينتج عددًا فرديًا من الأوجه، نترك آخر وجه فراغًا.
    for(const itemId of Object.keys(best.fillerBags || {})){
      const produced = n(best.fillerBags[itemId]) * repetitions;
      if(Math.abs(produced - Math.round(produced)) <= EPS) continue;
      for(let index = best.placements.length - 1; index >= 0; index--){
        const placement = best.placements[index];
        if(!placement.filler || placement.itemId !== itemId || placement.mode !== 'piece') continue;
        best.placements.splice(index, 1);
        best.fillerBags[itemId] = Math.max(0, n(best.fillerBags[itemId]) - 0.5);
        if(best.fillerModes?.[itemId]) best.fillerModes[itemId].piece = Math.max(0, n(best.fillerModes[itemId].piece) - 0.5);
        if(best.bags?.[itemId] !== undefined) best.bags[itemId] = Math.max(0, n(best.bags[itemId]) - 0.5);
        if(best.modes?.[itemId]) best.modes[itemId].piece = Math.max(0, n(best.modes[itemId].piece) - 0.5);
        best.addedArea = Math.max(0, n(best.addedArea) - area(placement));
        best.usedArea = Math.max(0, n(best.usedArea) - area(placement));
        const sheetArea = n(best.sheet?.width) * n(best.sheet?.length);
        best.wasteArea = Math.max(0, sheetArea - best.usedArea);
        best.utilization = sheetArea > 0 ? round(best.usedArea / sheetArea * 100, 4) : 0;
        break;
      }
    }
    return best;
  }

  function analyzeFillers(plan, rawFillers, options = {}){
    const rawById = new Map((rawFillers || []).map(item => [String(item?.id ?? ''), item]));
    const fillers = normalizeItems((rawFillers || []).map(item => ({ ...item, qty:Number.MAX_SAFE_INTEGER })))
      .map(item => ({ ...(rawById.get(String(item.id)) || {}), ...item }));
    return fillers.map(item => {
      let totalBags = 0, addedArea = 0;
      const fits = [];
      for(const pattern of (plan?.patterns || [])){
        const filled = fillPatternGaps(pattern, [item], options);
        const perSheet = n(filled.fillerBags?.[item.id]);
        if(perSheet > 0){
          const repetitions = Math.max(1, n(pattern.repetitions, 1));
          totalBags += perSheet * repetitions;
          addedArea += n(filled.addedArea) * repetitions;
          fits.push({ patternNumber:n(pattern.patternNumber), perSheet, repetitions, total:perSheet * repetitions, modes:filled.fillerModes?.[item.id] || {} });
        }
      }
      return { ...item, totalBags, addedArea:round(addedArea, 6), fits };
    }).filter(row => row.totalBags > 0).sort((a,b) => b.addedArea - a.addedArea || b.totalBags - a.totalBags);
  }

  // مقاسات الطلبية نفسها كمرشحين لحشو الفراغات: نفس المقاس، بكمية مفتوحة، ومعلَّم إنه زيادة عن المطلوب.
  function extrasFromItems(rawItems){
    return normalizeItems(rawItems).map(item => ({
      id:`extra-${item.id}`, label:item.label,
      length:item.length, width:item.width, gusset:item.gusset,
      qty:Number.MAX_SAFE_INTEGER, mode:'auto',
      extraOf:item.id, isExtra:true
    }));
  }

  function applyFillers(plan, rawFillers, options = {}){
    const rawById = new Map((rawFillers || []).map(item => [String(item?.id ?? ''), item]));
    const fillers = normalizeItems((rawFillers || []).map(item => ({ ...item, qty:Number.MAX_SAFE_INTEGER })))
      .map(item => ({ ...(rawById.get(String(item.id)) || {}), ...item }));
    if(!fillers.length) return plan;
    const patterns = (plan?.patterns || []).map(pattern => fillPatternGaps(pattern, fillers, options));
    const result = {
      ...plan,
      sheet:{ ...(plan?.sheet || {}) },
      patterns,
      items:[...(plan?.items || []).map(item => ({...item}))],
      completed:{ ...(plan?.completed || {}) }, remaining:{ ...(plan?.remaining || {}) }, perItem:{},
      fillerIds:fillers.map(item => item.id), fillTotals:{}, extras:{}
    };
    for(const filler of fillers){
      const produced = patterns.reduce((sum, pattern) => sum + n(pattern.fillerBags?.[filler.id]) * Math.max(1, n(pattern.repetitions, 1)), 0);
      if(produced <= 0) continue;
      result.fillTotals[filler.id] = produced;
      const extraOf = filler.extraOf ? String(filler.extraOf) : null;
      if(extraOf) result.extras[extraOf] = n(result.extras[extraOf]) + produced;
      result.items.push({ ...filler, qty:produced, isFiller:true, isExtra:!!extraOf, extraOf });
      result.completed[filler.id] = produced;
      result.remaining[filler.id] = 0;
    }
    const sheetArea = n(result.sheet.length) * n(result.sheet.width);
    result.usedArea = patterns.reduce((sum, pattern) => sum + n(pattern.usedArea) * Math.max(1, n(pattern.repetitions, 1)), 0);
    result.wasteArea = Math.max(0, n(result.totalSheets) * sheetArea - result.usedArea);
    result.wastePercent = result.totalSheets && sheetArea ? result.wasteArea / (result.totalSheets * sheetArea) * 100 : 0;
    result.utilization = 100 - result.wastePercent;
    result.wasteKg = result.wasteArea * n(result.sheet.grammage) / 10000000;
    result.wasteCost = result.wasteKg * n(result.sheet.priceKg);
    const itemUsedArea = Object.fromEntries(result.items.map(item => [item.id, 0]));
    const modeCounts = Object.fromEntries(result.items.map(item => [item.id, { single:0, piece:0 }]));
    for(const pattern of patterns){
      const repetitions = Math.max(1, n(pattern.repetitions, 1));
      for(const placement of pattern.placements) itemUsedArea[placement.itemId] = n(itemUsedArea[placement.itemId]) + area(placement) * repetitions;
      for(const item of result.items){
        modeCounts[item.id].single += n(pattern.modes?.[item.id]?.single) * repetitions;
        modeCounts[item.id].piece += n(pattern.modes?.[item.id]?.piece) * repetitions;
      }
    }
    for(const item of result.items){
      const used = n(itemUsedArea[item.id]);
      const completed = n(result.completed[item.id]);
      const actualCost = result.usedArea > 0 ? n(result.totalCost) * used / result.usedArea : 0;
      const theoreticalCost = used * n(result.sheet.grammage) / 10000000 * n(result.sheet.priceKg);
      result.perItem[item.id] = {
        id:item.id, label:item.label, requested:item.isFiller ? completed : n(item.qty), completed,
        remaining:n(result.remaining[item.id]), usedArea:round(used, 6),
        theoreticalCost:round(theoreticalCost, 4), actualCost:round(actualCost, 4),
        paperCostPerBag:completed > 0 ? round(actualCost / completed, 4) : 0,
        theoreticalCostPerBag:completed > 0 ? round(theoreticalCost / completed, 4) : 0,
        modeCounts:modeCounts[item.id], isFiller:!!item.isFiller
      };
    }
    ['usedArea','wasteArea','wastePercent','wasteKg','wasteCost','utilization'].forEach(key => { result[key] = round(result[key], 4); });
    return result;
  }

  // فحص مستقل: هل التوزيع ده قابل للقص بالمقص؟ (قص واحد في كل خطوة، من حرف القطعة لحرفها)
  function isGuillotineLayout(sheet, placements){
    const sw = n(sheet?.width), sh = n(sheet?.length);
    const rects = (placements || []).map(rect => ({ x:n(rect.x), y:n(rect.y), w:n(rect.w), h:n(rect.h) }));
    const xs = uniqueSorted([0, sw, ...rects.flatMap(r => [r.x, r.x + r.w])]).filter(v => v >= -1e-6 && v <= sw + 1e-6);
    const ys = uniqueSorted([0, sh, ...rects.flatMap(r => [r.y, r.y + r.h])]).filter(v => v >= -1e-6 && v <= sh + 1e-6);
    function check(x0, y0, x1, y1, subset){
      if(subset.length <= 1) return true;
      // قص رأسي على طول المنطقة كلها
      for(const x of xs){
        if(x <= x0 + 1e-6 || x >= x1 - 1e-6) continue;
        const left = [], right = [];
        let straddles = false;
        for(const r of subset){
          if(r.x < x - 1e-6 && r.x + r.w > x + 1e-6){ straddles = true; break; }
          if(r.x + r.w <= x + 1e-6) left.push(r); else right.push(r);
        }
        if(straddles || !left.length || !right.length) continue;
        return check(x0, y0, x, y1, left) && check(x, y0, x1, y1, right);
      }
      // قص أفقي على ارتفاع المنطقة كلها
      for(const y of ys){
        if(y <= y0 + 1e-6 || y >= y1 - 1e-6) continue;
        const top = [], bottom = [];
        let straddles = false;
        for(const r of subset){
          if(r.y < y - 1e-6 && r.y + r.h > y + 1e-6){ straddles = true; break; }
          if(r.y + r.h <= y + 1e-6) top.push(r); else bottom.push(r);
        }
        if(straddles || !top.length || !bottom.length) continue;
        return check(x0, y0, x1, y, top) && check(x0, y, x1, y1, bottom);
      }
      return false;
    }
    return check(0, 0, sw, sh, rects);
  }

  function uniqueSorted(values){
    return [...values].sort((a,b) => a - b).filter((value, index, array) => index === 0 || Math.abs(value - array[index - 1]) > 1e-6);
  }

  return {
    normalizeMode, normalizeItems, cutDimensions, allowedModes,
    buildPatternOnce, buildBestPattern, buildStripPatternOnce, planSheet,
    generateCandidateSheets, suggestSheets, analyzeFillers, fillPatternGaps, applyFillers, extrasFromItems,
    isGuillotineLayout, splitFreeRect, stateFromPattern, orderCuts,
    sheetWeightKg:(length, width, grammage) => n(length) * n(width) * n(grammage) / 10000000
  };
});
