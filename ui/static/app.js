'use strict';
/* The console of the P18 DNS service.
 *
 * The page keeps no state of its own about the group: every 700 ms it asks the console for the state (the nodes that the group printed, what each node
 * says about itself, the commands that ran) and draws it. A button posts what the form says; the console checks it, runs the fixed command and the
 * job appears in the list. All text that comes from outside (command output, zone data) is put in with textContent and never as HTML.
 */
(() => {
  const $ = (id) => document.getElementById(id);
  const SVGNS = 'http://www.w3.org/2000/svg';
  const reduceMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  // --- the token and the calls -------------------------------------------------------------------------------------------------------------------
  const query = new URLSearchParams(location.search);
  let token = query.get('t');
  try {
    if (token) sessionStorage.setItem('console-token', token); else token = sessionStorage.getItem('console-token');
  } catch (e) { /* no storage: the token stays in memory */ }
  if (query.has('t')) history.replaceState(null, '', location.pathname);

  async function api(method, path, body) {
    const init = { method, headers: { 'X-Console-Token': token || '' } };
    if (body !== undefined) { init.headers['Content-Type'] = 'application/json'; init.body = JSON.stringify(body); }
    let res;
    try { res = await fetch(path, init); } catch (e) { return { ok: false, status: 0, data: { error: 'cannot reach the console', local: 'err.unreachable' } }; }
    let data;
    try { data = await res.json(); } catch (e) { data = { error: 'the console sent something that is not JSON', local: 'err.notjson' }; }
    return { ok: res.ok, status: res.status, data };
  }

  // --- small helpers -----------------------------------------------------------------------------------------------------------------------------
  function h(tag, props, ...kids) {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(props || {})) {
      if (v === undefined || v === null || v === false) continue;
      if (k === 'class') e.className = v; else if (k === 'text') e.textContent = v; else e.setAttribute(k, v === true ? '' : v);
    }
    for (const kid of kids.flat(Infinity)) if (kid !== null && kid !== undefined && kid !== false) e.append(kid.nodeType ? kid : document.createTextNode(String(kid)));
    return e;
  }
  function s(tag, attrs, text) {
    const e = document.createElementNS(SVGNS, tag);
    for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
    if (text !== undefined) e.textContent = text;
    return e;
  }
  const setText = (e, t) => { if (e.textContent !== t) e.textContent = t; };
  const clock = (t) => new Date(t * 1000).toLocaleTimeString([], { hour12: false });
  const seconds = (a, b) => { const d = Math.max(0, b - a); return d < 10 ? d.toFixed(1) + ' s' : Math.round(d) + ' s'; };
  const num = (n) => (typeof n === 'number' ? n.toLocaleString(lang === 'es' ? 'es-ES' : 'en-US') : String(n));
  const ms = (n) => (n === null || n === undefined ? '–' : n < 10 ? n.toFixed(2) : n.toFixed(1));

  // --- the language ----------------------------------------------------------------------------------------------------------------------------
  // The catalogs are in i18n.js. Whatever the server says carries its English text and a key; in Spanish the key is looked up in I18N_ERR.
  const CAT = window.I18N || { en: {} };
  const ERR = window.I18N_ERR || {};
  let lang = 'en';
  try { lang = localStorage.getItem('console-lang') || ''; } catch (e) { /* no storage */ }
  if (!CAT[lang]) lang = String(navigator.language || 'en').toLowerCase().startsWith('es') ? 'es' : 'en';
  const fmt = (text, params) => text.replace(/\{(\w+)\}/g, (m, k) => (params && params[k] !== undefined && params[k] !== null ? params[k] : m));
  function lookup(key) {
    if (CAT[lang] && CAT[lang][key] !== undefined) return CAT[lang][key];
    return CAT.en[key];
  }
  const t = (key, params) => { const v = lookup(key); return v === undefined ? key : fmt(v, params); };
  // a word that the server sends (a role, a state, a status): in the catalog if it is there, as it came if not
  const word = (prefix, value) => (value !== null && value !== undefined && lookup(prefix + '.' + value) !== undefined ? t(prefix + '.' + value) : String(value ?? ''));
  // `code` and **bold** in a text of the catalog, as nodes: never HTML
  function rich(text) {
    return text.split(/(`[^`]+`|\*\*[^*]+\*\*)/).filter((x) => x !== '').map((part) => {
      if (part.startsWith('`')) return h('code', { text: part.slice(1, -1) });
      if (part.startsWith('**')) return h('b', { text: part.slice(2, -2) });
      return document.createTextNode(part);
    });
  }
  function errText(data) {
    if (!data) return t('err.generic');
    if (data.local) return t(data.local);
    if (lang !== 'en' && data.key && ERR[lang] && ERR[lang][data.key]) {
      const params = Object.assign({}, data.params || {});
      if (params.field) params.what = t('fld.' + params.field);
      if (params.state) params.state = word('state', params.state);
      return fmt(ERR[lang][data.key], params);
    }
    return data.error || t('err.generic');
  }
  function applyStatic() {
    document.documentElement.lang = lang;
    document.querySelectorAll('[data-i18n]').forEach((e) => e.replaceChildren(...rich(t(e.dataset.i18n))));
    document.querySelectorAll('[data-i18n-attr]').forEach((e) => {
      for (const pair of e.dataset.i18nAttr.split(';')) { const [attr, key] = pair.split(':'); e.setAttribute(attr, t(key)); }
    });
    document.querySelectorAll('.langbtn').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.lang === lang)));
  }
  function setLang(next) {
    if (!CAT[next] || next === lang) return;
    lang = next;
    try { localStorage.setItem('console-lang', lang); } catch (e) { /* no storage */ }
    applyStatic();
    for (const k of Object.values(dia.actors)) k.querySelector('.t').textContent = t('actor.' + (k.classList.contains('admin') ? 'admin' : 'clients'));
    for (const rec of jobEls.values()) rec.root.remove();
    jobEls.clear();
    for (const id of ['paneZones', 'paneNode', 'running', 'groupLine']) delete $(id).dataset.sig;
    ui.nodeSig = '';
    $('paneJobs').replaceChildren();
    if (S) { render(); for (const key of Object.keys(forms)) schedulePreview(key, true); }
  }
  document.querySelectorAll('.langbtn').forEach((b) => b.addEventListener('click', () => setLang(b.dataset.lang)));
  const jobLabel = (job) => (job.meta && job.meta.i18n ? t(job.meta.i18n.k, job.meta.i18n.p) : job.label);
  const stepLabel = (st) => (st.i18n ? t(st.i18n.k, st.i18n.p) : st.label);

  function toast(message, kind) {
    const el = h('div', { class: 'toast' + (kind === 'info' ? ' info' : '') }, h('b', { text: t(kind === 'info' ? 'toast.note' : 'toast.error') + ' ' }), message);
    $('toasts').append(el);
    setTimeout(() => el.remove(), 7000);
  }
  function copy(text, button) {
    const done = () => { const old = button.textContent; button.textContent = t('copied'); setTimeout(() => { button.textContent = old; }, 1100); };
    if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(text).then(done, () => fallbackCopy(text, done)); else fallbackCopy(text, done);
  }
  function fallbackCopy(text, done) {
    const area = h('textarea', { style: 'position:fixed;left:-999px' }); area.value = text; document.body.append(area); area.select();
    try { document.execCommand('copy'); done(); } catch (e) { toast(t('toast.copy_by_hand')); }
    area.remove();
  }

  // --- state of the page -------------------------------------------------------------------------------------------------------------------------
  let S = null;
  const ui = { tab: 'jobs', selected: null, formError: {}, off: new Set(), nodeSig: '', seq: null, jobs: null, finished: new Set(), crown: new Map(),
               activity: { admin: null, clients: null }, selectsReady: false, previewTimers: {}, previewSig: {} };

  // --- the diagram -------------------------------------------------------------------------------------------------------------------------------
  const CX = 480, CY = 280;
  const ADMIN = { x: 100, y: 280, w: 150, h: 62 }, CLIENTS = { x: 860, y: 280, w: 150, h: 62 };
  const layer = { links: $('gLinks'), alinks: $('gActorLinks'), actors: $('gActors'), nodes: $('gNodes'), badges: $('gBadges'), pulses: $('gPulses') };
  const dia = { size: 0, pos: new Map(), r: 34, slots: new Map(), ghosts: new Map(), links: new Map(), alinks: new Map(), actors: {}, badges: new Map() };

  function layoutFor(count) {
    const k = Math.max(count, 3);
    const ry = k <= 3 ? 150 : k <= 5 ? 172 : 192;
    dia.r = k <= 5 ? 36 : 30;
    dia.pos.clear();
    for (let i = 0; i < count; i++) {
      const a = -Math.PI / 2 + (2 * Math.PI * i) / count;
      dia.pos.set('n' + i, { x: CX + ry * 1.3 * Math.cos(a), y: CY + ry * Math.sin(a) });
    }
  }

  function makeActor(kind, box, title, sub) {
    const g = s('g', { class: 'actor ' + kind + ' dim', transform: 'translate(' + box.x + ',' + box.y + ')' });
    g.append(s('rect', { x: -box.w / 2, y: -box.h / 2, width: box.w, height: box.h, rx: 12 }),
             s('text', { class: 't', y: -3 }, title), s('text', { class: 's', y: 15 }, sub));
    layer.actors.append(g);
    return g;
  }
  dia.actors.admin = makeActor('admin', ADMIN, t('actor.admin'), 'admin_client');
  dia.actors.clients = makeActor('clients', CLIENTS, t('actor.clients'), 'adapters.clients');

  function edgePoint(from, to, radius) {
    const dx = to.x - from.x, dy = to.y - from.y, d = Math.hypot(dx, dy) || 1;
    return { x: to.x - (dx / d) * radius, y: to.y - (dy / d) * radius };
  }

  function rebuildLinks(ids) {
    layer.links.replaceChildren(); layer.alinks.replaceChildren(); dia.links.clear(); dia.alinks.clear();
    for (let i = 0; i < ids.length; i++) for (let j = i + 1; j < ids.length; j++) {
      const a = dia.pos.get(ids[i]), b = dia.pos.get(ids[j]);
      const line = s('line', { class: 'link', x1: a.x, y1: a.y, x2: b.x, y2: b.y });
      layer.links.append(line); dia.links.set(ids[i] + '|' + ids[j], line);
    }
    for (const id of ids) {
      const p = dia.pos.get(id);
      for (const [who, box] of [['admin', ADMIN], ['clients', CLIENTS]]) {
        const from = { x: box.x + (who === 'admin' ? box.w / 2 : -box.w / 2), y: box.y };
        const to = edgePoint(from, p, dia.r + 4);
        const line = s('line', { class: 'alink ' + who, x1: from.x, y1: from.y, x2: to.x, y2: to.y });
        layer.alinks.append(line); dia.alinks.set(who + ':' + id, line);
      }
    }
  }

  function makeSlot(id) {
    const p = dia.pos.get(id), r = dia.r;
    const slot = s('g', { transform: 'translate(' + p.x + ',' + p.y + ')' });
    const node = s('g', { class: 'node enter starting', tabindex: '0', role: 'button', 'aria-label': 'Node ' + id });
    const roleLabel = s('text', { class: 'role', y: -r - 14 }, t('role.starting'));
    const body = s('circle', { class: 'body', r });
    const halo = s('circle', { class: 'halo', r: r + 8 });
    const label = s('text', { class: 'id' }, id);
    const sub = s('text', { class: 'sub', y: r + 18 }, '');
    node.append(halo, body, label, roleLabel, sub);
    slot.append(node);
    node.addEventListener('click', () => selectNode(id));
    node.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); selectNode(id); } });
    layer.nodes.append(slot);
    setTimeout(() => node.classList.remove('enter'), 600);
    return { slot, node, roleLabel, sub, role: null };
  }

  function makeGhost(id) {
    const p = dia.pos.get(id);
    const g = s('g', { transform: 'translate(' + p.x + ',' + p.y + ')', opacity: '.32' });
    g.append(s('circle', { r: dia.r, fill: 'none', stroke: 'currentColor', 'stroke-dasharray': '4 6', 'stroke-width': '1.6', style: 'color:var(--muted)' }));
    layer.nodes.append(g);
    return g;
  }

  function syncDiagram(group) {
    const present = group.nodes.map((n) => n.id);
    const wanted = Math.max(group.expected || 0, present.length);
    const live = group.state === 'starting' || group.state === 'up' || group.state === 'stopping';
    const size = live ? wanted : 0;
    if (size !== dia.size) {
      for (const [, rec] of dia.slots) { rec.node.classList.add('leaving'); const slot = rec.slot; setTimeout(() => slot.remove(), 380); }
      for (const [, g] of dia.ghosts) g.remove();
      dia.slots.clear(); dia.ghosts.clear(); dia.size = size;
      layoutFor(size);
      $('net').classList.toggle('dense', size > 5);
      rebuildLinks(Array.from(dia.pos.keys()));
    }
    // nodes that the group has printed are real; the ones it has not printed yet are dashed slots
    for (const id of dia.pos.keys()) {
      if (present.includes(id)) {
        if (dia.ghosts.has(id)) { dia.ghosts.get(id).remove(); dia.ghosts.delete(id); }
        if (!dia.slots.has(id)) dia.slots.set(id, makeSlot(id));
      } else if (!dia.ghosts.has(id) && !dia.slots.has(id)) dia.ghosts.set(id, makeGhost(id));
    }
    for (const id of Array.from(dia.slots.keys())) if (!present.includes(id) && live) {
      const rec = dia.slots.get(id); rec.slot.remove(); dia.slots.delete(id);
    }
    for (const n of group.nodes) {
      const rec = dia.slots.get(n.id);
      if (rec) updateNode(rec, n, group);
    }
    const lead = group.leader;
    for (const [key, line] of dia.links) line.classList.toggle('lead', !!lead && key.split('|').includes(lead));
    $('empty').classList.toggle('gone', size > 0);
    layer.nodes.querySelectorAll('.node').forEach((e) => e.classList.toggle('selected', e.getAttribute('aria-label') === 'Node ' + ui.selected));
    for (const kind of ['admin', 'clients']) dia.actors[kind].classList.toggle('dim', !(group.state === 'up' && group.nodes.some((n) => n.up)));
  }

  function updateNode(rec, n, group) {
    const node = rec.node;
    const starting = !n.up && !n.seen;  // it has not answered yet: it is coming up, it is not down
    const down = !n.up && n.seen;
    const leader = n.up && n.role === 'leader';
    const stale = n.up && n.regime && n.regime !== 'fresh';
    node.classList.toggle('starting', starting);
    node.classList.toggle('down', down);
    node.classList.toggle('leader', leader);
    node.classList.toggle('stale', !!stale);
    const role = down ? t('role.down') : starting ? t('role.starting') : !n.up ? t('role.unknown') : n.joining ? t('role.joining') : (n.role ? word('role', n.role) : t('role.unknown'));
    setText(rec.roleLabel, role);
    let sub = '';
    if (n.up) sub = t('node.sub', { term: n.term ?? '–', idx: n.last_applied ?? '–' }) + (stale ? ' · ' + word('regime', n.regime) : '');
    setText(rec.sub, sub);
    if (leader && rec.role !== 'leader' && rec.role !== null && !reduceMotion) { node.classList.add('crown'); setTimeout(() => node.classList.remove('crown'), 1200); }
    rec.role = n.up ? n.role : rec.role;
  }

  // pulses: a dot that goes from one point to another -------------------------------------------------------------------------------------------
  function pulse(from, to, kind, duration) {
    if (!from || !to) return;
    const dot = s('circle', { class: 'pulse ' + kind, r: kind === 'repl' ? 5 : 4.5, cx: from.x, cy: from.y });
    layer.pulses.append(dot);
    if (reduceMotion) { setTimeout(() => dot.remove(), 300); return; }
    const t0 = performance.now(), d = duration || 700;
    const ease = (k) => (k < .5 ? 2 * k * k : 1 - Math.pow(-2 * k + 2, 2) / 2);
    const step = (now) => {
      const k = Math.min(1, (now - t0) / d), e = ease(k);
      dot.setAttribute('cx', from.x + (to.x - from.x) * e); dot.setAttribute('cy', from.y + (to.y - from.y) * e);
      dot.setAttribute('opacity', k > .85 ? String((1 - k) / .15) : '1');
      if (k < 1) requestAnimationFrame(step); else dot.remove();
    };
    requestAnimationFrame(step);
  }
  const point = (id) => dia.pos.get(id);
  const actorPoint = (kind) => { const b = kind === 'admin' ? ADMIN : CLIENTS; return { x: b.x + (kind === 'admin' ? b.w / 2 : -b.w / 2), y: b.y }; };
  const towards = (from, id) => { const p = point(id); return p ? edgePoint(from, p, dia.r + 4) : null; };

  setInterval(() => {  // the traffic of what is running now
    const a = ui.activity;
    if (a.admin && point(a.admin)) pulse(actorPoint('admin'), towards(actorPoint('admin'), a.admin), 'admin', 620);
    if (a.clients) a.clients.forEach((id, i) => { if (point(id)) setTimeout(() => pulse(actorPoint('clients'), towards(actorPoint('clients'), id), 'clients', 560), i * 45); });
  }, 650);

  // badges: a short note beside a node or an actor ------------------------------------------------------------------------------------------------
  function badge(key, anchor, lines, kind, direction) {
    if (!anchor) return;
    const old = dia.badges.get(key);
    if (old) { clearTimeout(old.timer); old.el.remove(); }
    const w = Math.max(...lines.map((l) => l.length)) * 6.6 + 22, hgt = 14 * lines.length + 12;
    const dx = direction.x * ((direction.dist || 0) + w / 2 * Math.abs(direction.x)), dy = direction.y * ((direction.dist || 0) + hgt / 2 * Math.abs(direction.y));
    // the outer group places it with translate() and the inner one is animated: a CSS transform would replace the attribute of the same element
    const x = Math.min(954 - w / 2, Math.max(6 + w / 2, anchor.x + dx)), y = Math.min(554 - hgt / 2, Math.max(6 + hgt / 2, anchor.y + dy));  // inside the picture
    const place = s('g', { transform: 'translate(' + x + ',' + y + ')' });
    const g = s('g', { class: 'badge in ' + kind });
    g.append(s('rect', { x: -w / 2, y: -hgt / 2, width: w, height: hgt, rx: 8 }));
    lines.forEach((l, i) => g.append(s('text', { y: -hgt / 2 + 17 + i * 14 }, l)));
    place.append(g);
    layer.badges.append(place);
    const timer = setTimeout(() => { place.remove(); dia.badges.delete(key); }, 14000);
    dia.badges.set(key, { el: place, timer });
  }
  function nodeBadge(id, lines, kind) {
    const p = point(id);
    if (!p) return;
    const vx = p.x - CX, vy = p.y - CY, d = Math.hypot(vx, vy) || 1;
    badge('node:' + id, p, lines, kind, { x: vx / d, y: vy / d, dist: dia.r + 40 });
  }

  function onFinished(job) {
    if (job.kind === 'group') {
      if (job.state === 'failed') toast(S.group.note ? t('toast.group_failed', { detail: S.group.note }) : t('toast.group_failed.generic'));
      return;
    }
    const admin = [...job.steps].reverse().find((st) => st.result && st.result.status && st.command.includes('admin_client'));
    if (admin) {
      const r = admin.result;
      const kind = r.status === 'accepted' ? 'ok' : r.status === 'refused' ? 'warn' : 'bad';
      const text = word('res', r.status) + ' · ' + (r.code || '?') + (r.leader ? ' → ' + r.leader : '');
      badge('admin', { x: ADMIN.x, y: ADMIN.y + ADMIN.h / 2 }, [text, r.version ? t('res.version', { v: r.version }) : (r.duplicate ? t('res.duplicate') : '')].filter(Boolean), kind, { x: 0, y: 1, dist: 12 });
      if (r.status === 'refused' && r.leader && job.meta.node) pulse(point(job.meta.node), point(r.leader), 'warn', 800);
    }
    const clients = job.steps.find((st) => st.result && st.result.all && st.result.nodes);
    if (clients) {
      const byPort = new Map(S.group.nodes.map((n) => [n.dns, n.id]));
      for (const [label, r] of Object.entries(clients.result.nodes)) {
        const id = byPort.get(parseInt(label.split(':').pop(), 10));
        if (!id) continue;
        const bad = r.timeouts || r.malformed || r.wrong;
        nodeBadge(id, [t('bd.answered', { n: num(r.answered) }), t('bd.p99', { ms: ms(r.p99_ms) })].concat(bad ? [(r.wrong ? t('bd.wrong', { n: num(r.wrong) }) + ' ' : '') + (r.timeouts ? t('bd.lost', { n: num(r.timeouts) }) : '')].filter(Boolean) : []), bad ? 'bad' : 'ok');
      }
    }
    if (job.state === 'failed' && !admin && !clients) {
      const st = job.steps.find((x) => x.state === 'failed');
      toast(st && st.tail.length ? t('toast.job_failed', { label: jobLabel(job), line: st.tail[st.tail.length - 1] }) : t('toast.job_failed.generic', { label: jobLabel(job) }));
    }
  }

  // --- selects and forms -----------------------------------------------------------------------------------------------------------------------
  function fillSelect(sel, items, keep) {
    const before = keep ? sel.value : null;
    sel.replaceChildren(...items.map((it) => h('option', { value: it.value, text: it.text })));
    if (before && items.some((it) => it.value === before)) sel.value = before;
  }
  function initSelects(settings) {
    fillSelect($('nodes'), settings.node_counts.map((n) => ({ value: n, text: String(n) })));
    fillSelect($('aKind'), settings.operations.map((o) => ({ value: o, text: o })));
    $('aKind').value = 'put_rrset';
    fillSelect($('aType'), settings.record_types.map((t) => ({ value: t, text: t })));
    fillSelect($('cType'), settings.query_types.map((t) => ({ value: t, text: t })));
    $('digBlock').hidden = !settings.dig;
    ui.selectsReady = true;
  }
  function showKindFields() {
    const kind = $('aKind').value;
    document.querySelectorAll('[data-for]').forEach((f) => { f.hidden = !f.dataset.for.split(' ').includes(kind); });
  }
  const forms = {
    start: () => ({ action: 'start', form: { nodes: $('nodes').value } }),
    example: () => ({ action: 'example_zone', form: {} }),
    verify: () => ({ action: 'write_and_verify', form: { address: $('vAddress').value } }),
    submit: () => ({ action: 'submit', form: { kind: $('aKind').value, node: $('aNode').value, zone: $('aZone').value, name: $('aName').value, type: $('aType').value,
                                              ttl: $('aTtl').value, ns: $('aNs').value, rdata: $('aData').value } }),
    clients: () => ({ action: 'clients', form: { name: $('cName').value, type: $('cType').value, clients: $('cClients').value, seconds: $('cSeconds').value, qps: $('cQps').value,
                                                 nodes: S ? S.group.nodes.map((n) => n.id).filter((id) => !ui.off.has(id)) : [], expect: $('cCheck').checked ? $('cExpect').value : undefined } }),
    dig: () => ({ action: 'dig', form: { node: $('dNode').value, name: $('dName').value, type: 'A' } }),
  };
  const targets = { start: ['cmdStart', null], example: ['cmdExample', null], verify: ['cmdVerify', 'errVerify'], submit: ['cmdSubmit', 'errSubmit'],
                    clients: ['cmdClients', 'errClients'], dig: ['cmdDig', null] };

  function schedulePreview(key, now) {
    clearTimeout(ui.previewTimers[key]);
    ui.previewTimers[key] = setTimeout(() => preview(key), now ? 0 : 250);
  }
  async function preview(key) {
    const [cmdId, errId] = targets[key];
    const request = forms[key]();
    const sig = JSON.stringify(request);
    const r = await api('POST', '/api/preview', request);
    if (JSON.stringify(forms[key]()) !== sig) return;  // the form changed while the console answered
    const cmd = $(cmdId), err = errId ? $(errId) : null;
    if (!r.ok || r.data.error) {
      cmd.replaceChildren(); if (err) setText(err, errText(r.data) || t('pv.cannot')); ui.formError[key] = true;
    } else {
      cmd.replaceChildren(document.createTextNode(r.data.commands.join('\n')));
      if (r.data.placeholder) cmd.append(h('div', { class: 'ph', text: t('pv.placeholder') }));
      if (err) setText(err, ''); ui.formError[key] = false;
    }
    renderControls();
  }
  for (const [key, ids] of Object.entries({ start: ['nodes'], verify: ['vAddress'], submit: ['aKind', 'aNode', 'aZone', 'aName', 'aType', 'aTtl', 'aNs', 'aData'],
                                            clients: ['cName', 'cType', 'cClients', 'cSeconds', 'cQps', 'cCheck', 'cExpect'], dig: ['dNode', 'dName'] })) {
    for (const id of ids) $(id).addEventListener(id === 'cCheck' || $(id).tagName === 'SELECT' ? 'change' : 'input', () => schedulePreview(key));
  }
  $('aKind').addEventListener('change', showKindFields);
  $('cCheck').addEventListener('change', () => { $('cExpect').disabled = !$('cCheck').checked; });

  async function act(path, body, errId) {
    const r = await api('POST', path, body);
    if (!r.ok) { if (errId) setText($(errId), errText(r.data)); else toast(errText(r.data) || t('act.refused')); } else if (errId) setText($(errId), '');
    tick();
  }
  $('btnStart').addEventListener('click', () => act('/api/group/start', { nodes: $('nodes').value }));
  $('btnStop').addEventListener('click', () => act('/api/group/stop', {}));
  $('btnExample').addEventListener('click', () => act('/api/admin/example-zone', {}));
  $('btnVerify').addEventListener('click', () => act('/api/admin/write-and-verify', { address: $('vAddress').value }, 'errVerify'));
  $('btnSubmit').addEventListener('click', () => act('/api/admin/submit', forms.submit().form, 'errSubmit'));
  $('btnClients').addEventListener('click', () => act('/api/clients/run', forms.clients().form, 'errClients'));
  $('btnDig').addEventListener('click', () => act('/api/dig', forms.dig().form));

  // --- controls --------------------------------------------------------------------------------------------------------------------------------
  function renderControls() {
    if (!S) return;
    const g = S.group, jobs = S.jobs;
    const up = g.state === 'up' && g.nodes.some((n) => n.up);
    const leader = !!g.leader;
    const busy = (kinds) => jobs.some((j) => kinds.includes(j.kind) && (j.state === 'running' || j.state === 'queued'));
    const set = (id, disabled, why) => { const b = $(id); b.disabled = !!disabled; b.title = disabled && why ? why : ''; };
    set('btnStart', !(g.state === 'stopped' || g.state === 'failed') || ui.formError.start, t('why.group_is', { state: word('state', g.state) }));
    set('btnStop', !(g.state === 'starting' || g.state === 'up'), t('why.not_running'));
    const needLeader = !up ? t('why.start_first') : !leader ? t('why.wait_leader') : '';
    const adminBusy = busy(['admin', 'verify']) ? t('why.admin_busy') : '';
    set('btnExample', needLeader || adminBusy, needLeader || adminBusy);
    set('btnVerify', needLeader || adminBusy || ui.formError.verify, needLeader || adminBusy || t('why.fix_addr'));
    set('btnSubmit', needLeader || adminBusy || ui.formError.submit, needLeader || adminBusy || t('why.fix_form'));
    const clientsBusy = busy(['clients', 'verify']) ? t('why.clients_busy') : '';
    set('btnClients', !up || clientsBusy || ui.formError.clients || !S.group.nodes.some((n) => !ui.off.has(n.id)), !up ? t('why.start_first') : clientsBusy || t('why.fix_form'));
    set('btnDig', !up || ui.formError.dig, t('why.start_first'));
    $('nodes').disabled = !(g.state === 'stopped' || g.state === 'failed');
    const up2 = g.nodes.filter((n) => n.up).length;
    let line;
    if (g.state === 'stopped') line = g.note_key === 'ended' ? t('gl.ended') : t('gl.not_running');
    else if (g.state === 'failed') line = t('gl.failed', { detail: g.note || t('gl.failed.generic') });
    else if (g.state === 'starting') line = t('gl.starting', { have: g.nodes.length, expected: g.expected });
    else if (g.state === 'stopping') line = t('gl.stopping');
    else line = g.leader ? t('gl.up', { up: up2, total: g.nodes.length, leader: g.leader }) : t('gl.up.noleader', { up: up2, total: g.nodes.length });
    const box = $('groupLine');
    box.classList.toggle('bad', g.state === 'failed');
    if (box.dataset.sig !== line) { box.replaceChildren(...rich(line)); box.dataset.sig = line; }
  }

  function renderSelectors(group) {
    const ids = group.nodes.map((n) => n.id);
    const sig = ids.join(',') + '|' + group.leader + '|' + group.state;
    if (sig === ui.nodeSig) return;
    ui.nodeSig = sig;
    fillSelect($('aNode'), [{ value: 'leader', text: group.leader ? t('sel.leader.is', { id: group.leader }) : t('sel.leader') }].concat(ids.map((id) => ({ value: id, text: id }))), true);
    fillSelect($('dNode'), ids.map((id) => ({ value: id, text: id })), true);
    ui.off.forEach((id) => { if (!ids.includes(id)) ui.off.delete(id); });
    $('cNodes').replaceChildren(...ids.map((id) => {
      const chip = h('button', { class: 'chip' + (ui.off.has(id) ? '' : ' on'), type: 'button', 'aria-pressed': String(!ui.off.has(id)), text: id });
      chip.addEventListener('click', () => {
        if (ui.off.has(id)) ui.off.delete(id); else ui.off.add(id);
        chip.classList.toggle('on', !ui.off.has(id)); chip.setAttribute('aria-pressed', String(!ui.off.has(id)));
        schedulePreview('clients', true);
      });
      return chip;
    }));
    for (const key of ['submit', 'verify', 'clients', 'dig', 'example']) schedulePreview(key, true);
  }

  function renderHeader(group, jobs) {
    const pill = $('groupPill');
    pill.className = 'pill s-' + group.state;
    const up = group.nodes.filter((n) => n.up).length;
    const counts = { have: group.nodes.length, expected: group.expected, up, total: group.nodes.length, leader: group.leader };
    const text = { stopped: t('pill.stopped'), failed: t('pill.failed'), stopping: t('pill.stopping'), starting: t('pill.starting', counts),
                   up: group.leader ? t('pill.up', counts) : t('pill.up.noleader', counts) }[group.state];
    setText($('groupPillText'), text);
    // what runs now
    const running = jobs.filter((j) => (j.state === 'running' || j.state === 'queued') && (j.kind !== 'group' || group.state === 'starting' || group.state === 'stopping'));
    const sig = running.map((j) => j.id + ':' + j.steps.findIndex((x) => x.state === 'running')).join(',');
    const bar = $('running');
    bar.hidden = running.length === 0;
    if (bar.dataset.sig === sig) return;
    bar.dataset.sig = sig;
    bar.replaceChildren(...running.map((j) => {
      const k = Math.max(0, j.steps.findIndex((x) => x.state === 'running')), st = j.steps[k];
      const item = h('div', { class: 'run-item' }, h('span', { class: 'spinner' }), h('b', { text: jobLabel(j) }),
                     j.steps.length > 1 ? h('span', { class: 'stepname', text: t('run.step', { k: k + 1, n: j.steps.length, label: stepLabel(st) }) }) : null,
                     h('code', { text: st ? st.command : '' }));
      if (j.kind !== 'group') { const b = h('button', { class: 'btn', type: 'button', text: t('run.cancel') }); b.addEventListener('click', () => act('/api/jobs/' + j.id + '/cancel', {})); item.append(b); }
      return item;
    }));
  }

  // --- the diagram follows the state -----------------------------------------------------------------------------------------------------------
  function renderDiagram(group, jobs) {
    syncDiagram(group);
    const events = group.events || [];
    if (ui.seq === null) ui.seq = events.length ? events[events.length - 1].seq : 0;
    for (const e of events) if (e.seq > ui.seq) { pulse(point(e.from), point(e.to), 'repl', 820); ui.seq = e.seq; }
    let admin = null, clients = null;
    for (const j of jobs) {
      if (j.state !== 'running') continue;
      const st = j.steps.find((x) => x.state === 'running');
      if (!st) continue;
      if (st.command.includes('p18.adapters.admin_client')) admin = j.meta.node || group.leader;
      else if (st.command.includes('p18.adapters.clients')) clients = j.meta.nodes || group.nodes.map((n) => n.id);
    }
    ui.activity.admin = admin; ui.activity.clients = clients;
    dia.actors.admin.classList.toggle('active', !!admin);
    dia.actors.clients.classList.toggle('active', !!clients);
    for (const [key, line] of dia.alinks) {
      const [who, id] = key.split(':');
      line.classList.toggle('active', who === 'admin' ? admin === id : !!clients && clients.includes(id));
    }
    // the jobs that ended since the last look
    if (ui.jobs === null) { ui.jobs = new Map(); for (const j of jobs) { ui.jobs.set(j.id, j.state); if (j.state !== 'running' && j.state !== 'queued') ui.finished.add(j.id); } return; }
    for (const j of jobs) {
      const was = ui.jobs.get(j.id);
      ui.jobs.set(j.id, j.state);
      if ((j.state !== 'running' && j.state !== 'queued') && !ui.finished.has(j.id)) { ui.finished.add(j.id); onFinished(j); }
    }
  }

  // --- the bottom panel ------------------------------------------------------------------------------------------------------------------------
  function setTab(name) {
    ui.tab = name;
    document.querySelectorAll('.tab').forEach((t) => { const on = t.dataset.tab === name; t.classList.toggle('on', on); t.setAttribute('aria-selected', String(on)); });
    for (const [n, id] of [['jobs', 'paneJobs'], ['zones', 'paneZones'], ['node', 'paneNode']]) $(id).classList.toggle('on', n === name);
  }
  document.querySelectorAll('.tab').forEach((t) => t.addEventListener('click', () => setTab(t.dataset.tab)));
  function selectNode(id) {
    ui.selected = id; setTab('node'); renderNode(true);
    layer.nodes.querySelectorAll('.node').forEach((e) => e.classList.toggle('selected', e.getAttribute('aria-label') === 'Node ' + id));
  }

  const jobEls = new Map();
  function resultView(step) {
    const r = step.result;
    if (!r || typeof r !== 'object') return null;
    if (r.status && ('code' in r || 'leader' in r)) {
      const cls = r.status === 'accepted' ? 'good' : r.status === 'refused' ? 'warntxt' : 'badtxt';
      return h('div', { class: 'result' }, h('span', { class: cls, text: word('res', r.status) }), ' · ', r.code || '', r.leader ? ' · ' + t('res.ask', { leader: r.leader }) : '',
               r.version ? ' · ' + t('res.version', { v: r.version }) : '', r.index ? ' · ' + t('res.index', { i: r.index }) : '', r.duplicate ? ' · ' + t('res.duplicate') : '');
    }
    if (r.all && r.nodes) {
      const byPort = new Map((S ? S.group.nodes : []).map((n) => [n.dns, n.id]));
      const rows = Object.entries(r.nodes).map(([label, v]) => [byPort.get(parseInt(label.split(':').pop(), 10)) || label, v]).concat([[t('t.all'), r.all]]);
      const cols = [[t('t.sent'), (v) => num(v.sent)], [t('t.answered'), (v) => num(v.answered)], ['NOERROR', (v) => num(v.rcodes.NOERROR || 0)], ['NXDOMAIN', (v) => num(v.rcodes.NXDOMAIN || 0)],
                    ['REFUSED', (v) => num(v.rcodes.REFUSED || 0)], [t('t.lost'), (v) => num(v.timeouts), true], [t('t.malformed'), (v) => num(v.malformed), true], [t('t.wrong'), (v) => num(v.wrong), true],
                    ['p50 ms', (v) => ms(v.p50_ms)], ['p99 ms', (v) => ms(v.p99_ms)], ['max ms', (v) => ms(v.max_ms)]];
      const table = h('table', { class: 't' }, h('thead', {}, h('tr', {}, h('th', { text: t('t.node') }), cols.map((c) => h('th', { text: c[0] })))),
                      h('tbody', {}, rows.map(([id, v]) => h('tr', {}, h('td', { text: id }), cols.map((c) => { const cell = c[1](v); return h('td', { class: c[2] && cell !== '0' ? 'neg' : '', text: cell }); })))));
      return h('div', { class: 'result' }, h('div', { text: t('res.clients', { clients: r.clients, seconds: r.seconds, qps: num(Math.round(r.qps_achieved)) }) }), table);
    }
    return null;
  }

  function createJob(job) {
    const stateEl = h('span', { class: 'state' }), label = h('span', { class: 'jl' }), when = h('span', { class: 'when' });
    const steps = job.steps.map((st) => {
      const state = h('span', { class: 'state' }), cmd = h('code', { text: st.command }), out = h('pre', { class: 'out' }), result = h('div');
      const btn = h('button', { class: 'copy', type: 'button', text: t('copy') });
      btn.addEventListener('click', () => copy(st.command, btn));
      const label = h('span', { class: 'sl' });
      const root = h('div', { class: 'step' }, h('div', { class: 'head' }, state, label), h('div', { class: 'cmdline' }, cmd, btn), out, result);
      return { root, state, label, out, result, sig: '' };
    });
    const root = h('details', { class: 'job' }, h('summary', {}, stateEl, label, when), h('div', { class: 'steps' }, steps.map((x) => x.root)));
    const rec = { root, stateEl, label, when, steps, detail: null, fetching: false, detailState: '' };
    root.addEventListener('toggle', () => { if (root.open) fetchDetail(job.id, rec, true); });
    return rec;
  }
  async function fetchDetail(id, rec, force) {
    if (rec.fetching) return;
    rec.fetching = true;
    const r = await api('GET', '/api/jobs/' + id);
    rec.fetching = false;
    if (r.ok) { rec.detail = r.data; rec.detailState = r.data.state; if (S) updateJob(rec, S.jobs.find((j) => j.id === id) || r.data); }
  }
  function updateJob(rec, job) {
    rec.stateEl.className = 'state ' + job.state; setText(rec.stateEl, word('js', job.state));
    setText(rec.label, jobLabel(job));
    const end = job.finished || S.now;
    setText(rec.when, clock(job.created) + ' · ' + seconds(job.created, end));
    job.steps.forEach((st, i) => {
      const view = rec.steps[i];
      if (!view) return;
      view.state.className = 'state ' + st.state; setText(view.state, word('js', st.state) + (st.returncode !== null && st.returncode !== 0 ? ' (' + st.returncode + ')' : ''));
      setText(view.label, stepLabel(st));
      const full = rec.root.open && rec.detail && rec.detail.steps[i] && rec.detail.steps[i].lines;
      let lines = full ? rec.detail.steps[i].lines : st.tail;
      let text = lines.join('\n');
      if (full && rec.detail.steps[i].dropped) text = t('out.dropped', { n: rec.detail.steps[i].dropped }) + '\n' + text;
      if (view.out.textContent !== text) { const stick = view.out.scrollTop + view.out.clientHeight >= view.out.scrollHeight - 4; view.out.textContent = text; if (stick) view.out.scrollTop = view.out.scrollHeight; }
      const sig = JSON.stringify(st.result) + S.group.nodes.map((n) => n.dns + n.id).join();
      if (view.sig !== sig) { view.sig = sig; const rv = resultView(st); view.result.replaceChildren(...(rv ? [rv] : [])); }
    });
    if (rec.root.open && (job.state === 'running' || rec.detailState !== job.state)) fetchDetail(job.id, rec);
  }
  function renderJobs(jobs) {
    const pane = $('paneJobs');
    setText($('countJobs'), jobs.length ? String(jobs.length) : '');
    if (!jobs.length) { if (!pane.querySelector('.none')) { pane.replaceChildren(h('div', { class: 'none', text: t('jobs.none') })); } jobEls.clear(); return; }
    pane.querySelectorAll('.none').forEach((e) => e.remove());
    jobs.forEach((job, index) => {
      let rec = jobEls.get(job.id);
      if (!rec) { rec = createJob(job); jobEls.set(job.id, rec); }
      const at = pane.children[index];
      if (at !== rec.root) pane.insertBefore(rec.root, at || null);
      updateJob(rec, job);
    });
    for (const [id, rec] of jobEls) if (!jobs.some((j) => j.id === id)) { rec.root.remove(); jobEls.delete(id); }
  }

  function renderZones(zones) {
    setText($('countZones'), zones.length ? String(zones.length) : '');
    const sig = JSON.stringify(zones.map((z) => [z.zone, z.version, z.hash]));
    const pane = $('paneZones');
    if (pane.dataset.sig === sig) return;
    pane.dataset.sig = sig;
    if (!zones.length) { pane.replaceChildren(h('div', { class: 'none', text: t('z.none') })); return; }
    pane.replaceChildren(...zones.map((z) => h('div', { class: 'zone' },
      h('h3', {}, z.zone, h('span', { text: t('z.meta', { v: z.version, hash: z.hash.slice(0, 12), n: z.total }) })),
      h('table', { class: 't left' }, h('thead', {}, h('tr', {}, ['z.name', 'z.type', 'z.ttl', 'z.data'].map((c) => h('th', { text: t(c) })))),
        h('tbody', {}, z.records.map((r) => h('tr', {}, h('td', { text: r.name }), h('td', { text: r.type }), h('td', { text: String(r.ttl) }), h('td', { text: (r.rdata || []).join('  ·  ') }))))))));
  }

  function renderNode(force) {
    const pane = $('paneNode');
    const n = S && S.group.nodes.find((x) => x.id === ui.selected);
    setText($('nodeTitle'), ui.selected || '');
    if (!n) { if (pane.dataset.sig !== 'none') { pane.dataset.sig = 'none'; pane.replaceChildren(h('div', { class: 'none', text: t('n.none') })); } return; }
    const sig = JSON.stringify(n) + S.settings.group_dir + lang;
    if (!force && pane.dataset.sig === sig) return;
    pane.dataset.sig = sig;
    const kv = [[t('n.role'), n.up ? (n.role ? word('role', n.role) : t('role.unknown')) : t('role.down')], [t('n.regime'), n.regime ? word('regime', n.regime) : '–'], [t('n.term'), n.term ?? '–'],
                [t('n.leader'), n.leader || '–'], [t('n.index'), (n.last_applied ?? '–') + ' / ' + (n.commit_index ?? '–') + ' / ' + (n.last_index ?? '–')],
                [t('n.recovery'), n.recovery_ms === null || n.recovery_ms === undefined ? '–' : n.recovery_ms + ' ms'],
                [t('n.dns'), '127.0.0.1:' + n.dns], [t('n.admin'), '127.0.0.1:' + n.admin]];
    if (n.divergent && n.divergent.length) kv.push([t('n.divergent'), n.divergent.join(', ')]);
    const repl = Object.entries(n.replication || {});
    const dir = S.settings.group_dir;
    const cmds = ['dig @127.0.0.1 -p ' + n.dns + ' www.example.test. +norecurse',
                  'PYTHONPATH=src python3 -m p18.adapters.admin_client --node 127.0.0.1:' + n.admin + ' --credentials ' + dir + '/keys/root.json status'];
    pane.replaceChildren(
      h('h3', { text: t('n.title', { id: n.id }) }),
      h('dl', { class: 'kv' }, kv.map(([k, v]) => [h('dt', { text: k }), h('dd', { text: String(v) })])),
      repl.length ? h('div', {}, h('div', { class: 'blocktitle', text: t('n.repl.title') }),
        h('table', { class: 't' }, h('thead', {}, h('tr', {}, ['n.repl.follower', 'n.repl.match', 'n.repl.lag'].map((c) => h('th', { text: t(c) })))),
          h('tbody', {}, repl.map(([id, v]) => h('tr', {}, h('td', { text: id }), h('td', { text: String(v.match_index) }), h('td', { text: String(v.lag_entries) })))))) : null,
      h('div', { class: 'blocktitle', text: t('n.cmds') }),
      h('div', { class: 'cmds' }, cmds.map((c) => { const b = h('button', { class: 'copy', type: 'button', text: t('copy') }); b.addEventListener('click', () => copy(c, b));
                                                   return h('div', { class: 'cmdline', style: 'display:flex;gap:8px;align-items:flex-start' }, h('code', { text: c, style: 'flex:1;word-break:break-all;white-space:pre-wrap;font-size:11.5px' }), b); })));
  }

  // --- everything ------------------------------------------------------------------------------------------------------------------------------
  function render() {
    if (!ui.selectsReady) { initSelects(S.settings); showKindFields(); for (const key of Object.keys(forms)) schedulePreview(key, true); }
    renderSelectors(S.group);
    renderHeader(S.group, S.jobs);
    renderDiagram(S.group, S.jobs);
    renderControls();
    renderJobs(S.jobs);
    renderZones(S.group.zones);
    renderNode(false);
  }

  function banner(message) {
    const b = $('banner');
    b.hidden = !message;
    if (message) b.textContent = message;
  }

  let inflight = false, failures = 0;
  async function tick() {
    if (inflight) return;
    inflight = true;
    const r = await api('GET', '/api/state');
    inflight = false;
    if (!r.ok) {
      failures++;
      if (r.status === 403) banner(t('ban.refused'));
      else if (failures >= 2) banner(t('ban.lost'));
      return;
    }
    failures = 0; banner(null); S = r.data;
    try { render(); } catch (e) { console.error(e); banner(t('ban.draw', { msg: e.message })); }
  }

  applyStatic();
  if (!token) banner(t('ban.token'));
  setInterval(tick, 700);
  tick();
})();
