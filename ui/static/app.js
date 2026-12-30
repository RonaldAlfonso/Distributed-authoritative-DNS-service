"use strict";
// La página de la consola. Lee el estado cada medio segundo (/api/state), dibuja el mapa, los eventos y la replicación, y corre las acciones
// (/api/run) mostrando antes el comando exacto (/api/preview). Todo texto que viene del servidor entra como texto, nunca como HTML.

const params = new URLSearchParams(location.search);
if (params.get("t")) { sessionStorage.setItem("p18token", params.get("t")); history.replaceState(null, "", "/" + location.hash); }
const TOKEN = sessionStorage.getItem("p18token") || "";

const SVGNS = "http://www.w3.org/2000/svg";
const COLORS = { leader: "#fbbf24", follower: "#60a5fa", candidate: "#a78bfa", none: "#475569",
  fresh: "#34d399", stale: "#fbbf24", expired: "#f87171", starting: "#94a3b8" };
const MSG = { AppendEntries: ["#fbbf24", 4], InstallSnapshot: ["#f472b6", 5], PreVote: ["#a78bfa", 4], RequestVote: ["#a78bfa", 5],
  PreVoteReply: ["#c4b5fd", 3], VoteReply: ["#c4b5fd", 3], AppendReply: ["#93c5fd", 3], SnapshotReply: ["#f9a8d4", 3] };

let state = null, seq = 0, events = [], guide = null, positions = {}, particles = [], lastPoll = 0;
const watched = new Map(); // job id -> callback de cuando cambia
const shown = new Set();    // las tarjetas a la vista: su comando se recalcula cuando el grupo cambia
let groupSignature = "";

// --- utilidades -------------------------------------------------------------------------------------------------------------------------

function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === "class") node.className = v; else if (k.startsWith("on")) node.addEventListener(k.slice(2), v); else if (v !== undefined && v !== null) node.setAttribute(k, v);
  }
  for (const c of children.flat()) if (c !== null && c !== undefined) node.append(c.nodeType ? c : document.createTextNode(String(c)));
  return node;
}
function svg(tag, attrs, text) {
  const node = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs || {})) node.setAttribute(k, v);
  if (text !== undefined) node.textContent = text;
  return node;
}
async function api(path, body) {
  const opts = { headers: { "X-Console-Token": TOKEN } };
  if (body !== undefined) { opts.method = "POST"; opts.headers["Content-Type"] = "application/json"; opts.body = JSON.stringify(body); }
  const res = await fetch(path, opts);
  const data = await res.json().catch(() => ({ error: "respuesta ilegible" }));
  if (!res.ok) throw new Error(data.error || ("error " + res.status));
  return data;
}
function clock(ms) {
  if (!ms) return "";
  const d = new Date(ms);
  return d.toLocaleTimeString("es", { hour12: false }) + "." + String(d.getMilliseconds()).padStart(3, "0");
}
const roleName = r => ({ leader: "líder", follower: "seguidor", candidate: "candidato" }[r] || "—");
const dockerName = s => ({ running: "corriendo", paused: "congelado", isolated: "aislado (sin red)", exited: "caído", missing: "sin contenedor",
  created: "creado", dead: "muerto", restarting: "reiniciando" }[s] || s);

// --- estado -----------------------------------------------------------------------------------------------------------------------------

async function poll() {
  try {
    const data = await api("/api/state?since=" + seq);
    document.getElementById("conn").textContent = "conectado";
    const before = state;
    state = data;
    if (data.group.events.length) { events = events.concat(data.group.events).slice(-250); seq = data.group.seq; renderEvents(data.group.events.length); }
    if (data.group.seq < seq) { seq = data.group.seq; events = []; renderEvents(0); } // un grupo nuevo
    spawnMessages(before, data);
    render();
    // una tarjeta decide su comando con el grupo de ese momento ("el líder", "el aislado"...): si el grupo cambió, las que se ven lo vuelven a pedir
    const sig = data.group.deployed ? data.group.nodes.map(n => n.id + ":" + n.docker + ":" + (n.status ? n.status.role : "")).join() : "none";
    if (sig !== groupSignature) { groupSignature = sig; for (const r of shown) if (!r.busy) r.preview(); }
    for (const [id, cb] of watched) {
      const job = data.jobs.find(j => j.id === id);
      if (job) cb(job);
    }
  } catch (e) {
    document.getElementById("conn").textContent = "sin conexión: " + e.message;
  }
  setTimeout(poll, 500);
}

function render() {
  renderSummary(); renderMap(); renderOps(); renderLab(); renderJobs();
}

function renderSummary() {
  const box = document.getElementById("summary");
  box.replaceChildren();
  const g = state.group;
  if (!g.deployed) { box.append(el("span", { class: "chip warn" }, "no hay grupo desplegado: empieza por «Levantar el grupo»")); return; }
  const leaders = g.nodes.filter(n => n.status && n.status.role === "leader");
  const terms = g.nodes.filter(n => n.status).map(n => n.status.term);
  const up = g.nodes.filter(n => n.docker === "running").length;  // vivos y en la red: los que cuentan para la mayoría
  const cut = g.nodes.filter(n => n.docker === "isolated" || n.docker === "paused").length;  // vivos, pero aislados o congelados
  box.append(el("span", { class: "chip" }, g.nodes.length + " nodos · " + up + " en la red" + (cut ? " · " + cut + " aislado o congelado" : "")));
  box.append(el("span", { class: "chip " + (leaders.length === 1 ? "ok" : "bad") }, leaders.length === 1 ? "líder: " + leaders[0].id : (leaders.length ? "líderes: " + leaders.map(l => l.id).join(", ") : "sin líder")));
  if (terms.length) box.append(el("span", { class: "chip" }, "término " + Math.max(...terms)));
  const majority = Math.floor(g.nodes.length / 2) + 1;
  box.append(el("span", { class: "chip " + (up >= majority ? "ok" : "bad") }, "mayoría: " + majority + (up >= majority ? " ✓" : " ✗")));
  box.append(el("span", { class: "chip" }, g.image || ""));
}

// --- el mapa ----------------------------------------------------------------------------------------------------------------------------

function layout(nodes) {
  const cx = 330, cy = 215, r = nodes.length > 5 ? 175 : 160;
  positions = {};
  nodes.forEach((n, i) => {
    const a = -Math.PI / 2 + 2 * Math.PI * i / nodes.length;
    positions[n.id] = [cx + r * Math.cos(a), cy + r * Math.sin(a)];
  });
  positions.__admin = [70, 430];
}

function renderMap() {
  const map = document.getElementById("map");
  const g = state.group;
  map.replaceChildren();
  if (!g.deployed) {
    map.append(svg("text", { x: 330, y: 230, "text-anchor": "middle", fill: "#94a3b8", "font-size": 18 }, "Sin grupo. Usa «Levantar el grupo» en el recorrido."));
    return;
  }
  layout(g.nodes);
  const byId = Object.fromEntries(g.nodes.map(n => [n.id, n]));
  const leader = g.nodes.find(n => n.status && n.status.role === "leader");
  // líneas de replicación: del líder a cada seguidor, con el atraso que el líder ve
  if (leader) {
    const repl = (leader.status.replication) || {};
    for (const n of g.nodes) {
      if (n.id === leader.id) continue;
      const [x1, y1] = positions[leader.id], [x2, y2] = positions[n.id];
      const r = repl[n.id];
      const lag = r ? r.lag_entries : null;
      const ok = n.docker === "running";
      map.append(svg("line", { x1, y1, x2, y2, stroke: ok ? (lag ? "#fbbf24" : "#334155") : "#3b1d24", "stroke-width": lag ? 3 : 2, "stroke-dasharray": ok ? "" : "6 6" }));
      if (r) {
        const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
        map.append(svg("text", { x: mx, y: my - 4, "text-anchor": "middle", fill: lag ? "#fbbf24" : "#64748b", "font-size": 11 }, lag ? "atraso " + lag : "al día"));
      }
    }
  }
  map.append(svg("g", { id: "particles" }));  // los mensajes, debajo de los nodos: entran al círculo y no tapan su texto
  // el administrador
  const [ax, ay] = positions.__admin;
  map.append(svg("rect", { x: ax - 55, y: ay - 18, width: 110, height: 36, rx: 9, fill: "#2a1f3a", stroke: "#f472b6" }));
  map.append(svg("text", { x: ax, y: ay + 5, "text-anchor": "middle", fill: "#f9a8d4", "font-size": 13 }, "administrador"));
  for (const n of g.nodes) {
    const [x, y] = positions[n.id];
    const s = n.status;
    const role = s ? s.role : "none";
    const down = !["running", "isolated", "paused"].includes(n.docker);  // congelado sigue vivo: no se tacha
    const grp = svg("g", { class: "node" });
    grp.append(svg("circle", { cx: x, cy: y, r: 47, fill: "none", stroke: s ? (COLORS[s.regime] || "#475569") : "#1f2937", "stroke-width": 5 }));
    grp.append(svg("circle", { cx: x, cy: y, r: 40, fill: down ? "#111827" : "#132038", stroke: down ? "#374151" : COLORS[role], "stroke-width": 3 }));
    grp.append(svg("text", { x, y: y - 10, "text-anchor": "middle", fill: down ? "#6b7280" : "#e2e8f0", "font-size": 17, "font-weight": 700 }, n.id));
    const inner = s ? roleName(role) : down ? "" : ({ isolated: "sin red", paused: "congelado" }[n.docker] || "no responde");
    if (inner) grp.append(svg("text", { x, y: y + 7, "text-anchor": "middle", fill: s ? COLORS[role] : "#94a3b8", "font-size": 12 }, inner));
    if (s) grp.append(svg("text", { x, y: y + 22, "text-anchor": "middle", fill: "#94a3b8", "font-size": 11 }, "T" + s.term + " · ap " + s.last_applied + "/" + s.commit_index));
    // la etiqueta de Docker y del régimen, debajo
    const tag = n.docker === "running" ? (s ? s.regime : "no responde") : dockerName(n.docker);
    const tagColor = n.docker === "running" ? (s ? (COLORS[s.regime] || "#94a3b8") : "#f87171") : (n.docker === "paused" ? "#22d3ee" : n.docker === "isolated" ? "#fbbf24" : "#f87171");
    grp.append(svg("text", { x, y: y + 64, "text-anchor": "middle", fill: tagColor, "font-size": 12, "font-weight": 600 }, tag));
    if (down) {
      grp.append(svg("line", { x1: x - 26, y1: y - 26, x2: x + 26, y2: y + 26, stroke: "#f87171", "stroke-width": 4 }));
      grp.append(svg("line", { x1: x - 26, y1: y + 26, x2: x + 26, y2: y - 26, stroke: "#f87171", "stroke-width": 4 }));
    }
    if (n.docker === "paused") grp.append(svg("circle", { cx: x, cy: y, r: 40, fill: "#22d3ee", opacity: 0.12, stroke: "#22d3ee", "stroke-width": 2, "stroke-dasharray": "3 4" }));
    if (n.docker === "isolated") grp.append(svg("circle", { cx: x, cy: y, r: 56, fill: "none", stroke: "#fbbf24", "stroke-width": 2, "stroke-dasharray": "4 5" }));
    map.append(grp);
  }
}

// Los mensajes: de los contadores que subieron desde la lectura anterior, con el destino deducido del rol.
function spawnMessages(before, now) {
  if (!before || !now.group.deployed || !before.group.deployed) return;
  const nodes = now.group.nodes;
  const running = nodes.filter(n => n.docker === "running").map(n => n.id);
  const leader = nodes.find(n => n.status && n.status.role === "leader");
  const candidates = nodes.filter(n => n.status && n.status.role === "candidate").map(n => n.id);
  const voters = nodes.filter(n => n.rates && (n.rates.sent.RequestVote || n.rates.sent.PreVote)).map(n => n.id);
  for (const n of nodes) {
    if (!n.rates) continue;
    for (const [type, count] of Object.entries(n.rates.sent)) {
      if (!count) continue;
      let targets;
      if (type === "AppendEntries" || type === "InstallSnapshot" || type === "PreVote" || type === "RequestVote") targets = running.filter(id => id !== n.id);
      else if (type === "AppendReply" || type === "SnapshotReply") targets = leader ? [leader.id] : [];
      else targets = (candidates.length ? candidates : voters).filter(id => id !== n.id);
      const shown = Math.min(count, type === "AppendEntries" ? targets.length * 2 : 4);
      for (let k = 0; k < shown; k++) {
        const to = targets[k % Math.max(1, targets.length)];
        if (!to) continue;
        particles.push({ from: n.id, to, type, start: performance.now() + (k / Math.max(1, shown)) * 450, dur: 420 });
      }
    }
  }
  // una escritura en curso: del administrador al líder
  if (now.jobs.some(j => j.state === "running" && j.kind === "admin") && leader) {
    particles.push({ from: "__admin", to: leader.id, type: "admin", start: performance.now(), dur: 600 });
  }
  if (particles.length > 400) particles = particles.slice(-400);
}

function animate(t) {
  const layer = document.getElementById("particles");
  if (layer) {
    layer.replaceChildren();
    particles = particles.filter(p => t < p.start + p.dur);
    for (const p of particles) {
      if (t < p.start) continue;
      const a = positions[p.from], b = positions[p.to];
      if (!a || !b) continue;
      const f = (t - p.start) / p.dur;
      const x = a[0] + (b[0] - a[0]) * f, y = a[1] + (b[1] - a[1]) * f;
      const [color, size] = p.type === "admin" ? ["#f472b6", 6] : (MSG[p.type] || ["#e2e8f0", 3]);
      layer.append(svg("circle", { cx: x, cy: y, r: size, fill: color, opacity: 0.95 }));
    }
  }
  requestAnimationFrame(animate);
}

// --- eventos y replicación --------------------------------------------------------------------------------------------------------------

function renderEvents(fresh) {
  const box = document.getElementById("events");
  if (!events.length) { box.replaceChildren(el("p", { class: "empty" }, "Sin eventos todavía.")); return; }
  box.replaceChildren(...events.slice().reverse().slice(0, 160).map((e, i) =>
    el("div", { class: "ev " + (e.stage || e.kind) + (i < fresh ? " fresh" : "") }, el("span", { class: "t" }, clock(e.t)), el("span", { class: "n" }, e.node || ""),
      el("span", { class: "x" }, e.text))));
}

function renderOps() {
  const box = document.getElementById("ops");
  const ops = (state.group.ops || []).filter(o => o.appended || o.refused.length).slice(-4).reverse();
  if (!ops.length) { box.replaceChildren(el("p", { class: "empty" }, "Todavía no hay escrituras.")); return; }
  box.replaceChildren(...ops.map(op => {
    const rows = [];
    const t0 = op.appended ? op.appended.t : null;
    if (op.appended) {
      const applied = Object.entries(op.applied).sort((a, b) => a[1].t - b[1].t);
      const max = Math.max(50, ...applied.map(([, v]) => v.t - t0));
      rows.push(el("div", { class: "row" }, el("b", {}, op.appended.node), el("div", { class: "bar" }, el("i", { class: "lead", style: "left:0" })), el("span", {}, "agregó · índice " + op.appended.index)));
      for (const [node, v] of applied) {
        const dt = Math.max(0, v.t - t0);
        rows.push(el("div", { class: "row" }, el("b", {}, node), el("div", { class: "bar" }, el("i", { style: "left:" + Math.min(97, 100 * dt / max) + "%" })),
          el("span", {}, (v.accepted ? "aplicó" : "rechazó") + " +" + dt.toFixed(1) + " ms")));
      }
    }
    const head = el("div", { class: "head" }, el("span", { class: "id" }, op.id),
      el("span", {}, op.replied ? ("respuesta: " + op.replied.status + " (" + op.replied.code + ")" + (t0 ? " +" + (op.replied.t - t0).toFixed(1) + " ms" : "")) : (op.appended ? "esperando…" : "")));
    const refused = op.refused.length ? el("div", { class: "refused" }, op.refused.map(r => r.node + ": " + r.code).join(" · ")) : null;
    return el("div", { class: "op" }, head, rows, refused);
  }));
}

// --- acciones: vista previa, correr y seguir --------------------------------------------------------------------------------------------

// Un bloque que prepara una acción: muestra el comando, lo corre y sigue su salida.
function runner(action, getParams, opts = {}) {
  const box = el("div", { class: "runner" });
  const cmds = el("div", {});
  const err = el("div", { class: "error" });
  const out = el("div", {});
  const run = el("button", { class: opts.danger ? "danger" : "" }, opts.label || "Ejecutar");
  const refresh = el("button", { class: "secondary" }, "Ver comando");
  async function preview() {
    err.textContent = "";
    try {
      const p = await api("/api/preview", { action, params: getParams() });
      cmds.replaceChildren(...p.steps.map(s => el("div", { class: "cmd" }, el("span", { class: "lbl" }, s.label), s.command)));
      run.disabled = false;
    } catch (e) { cmds.replaceChildren(); err.className = "blocked"; err.textContent = e.message; run.disabled = true; }  // por qué ahora no se puede: un aviso, no un fallo
  }
  run.addEventListener("click", async () => {
    err.textContent = ""; err.className = "error"; run.disabled = true; box.busy = true;
    try {
      const { job } = await api("/api/run", { action, params: getParams() });
      follow(job, out, () => { run.disabled = false; box.busy = false; if (opts.onDone) opts.onDone(); });
    } catch (e) { err.textContent = e.message; run.disabled = false; box.busy = false; }
  });
  refresh.addEventListener("click", preview);
  box.append(cmds, err, el("div", { class: "form" }, refresh, run), out);
  box.preview = preview;
  return box;
}

// el estado de un paso, en palabras: "answered" es una respuesta del servicio que dice que no, y se nombra con lo que dijo
function stateName(s) {
  if (s.state !== "answered") return s.state;
  return (s.result && s.result.status) || "respondió que no";
}

function emptyOutput(state) {
  return { queued: "en cola…", running: "…", skipped: "(no se corrió)", cancelled: "(cancelado)" }[state] || "(sin salida)";
}

function follow(jobId, out, done) {
  async function show() {
    try {
      const job = await api("/api/jobs/" + jobId);
      out.replaceChildren(...job.steps.map(s => el("div", {},
        el("div", {}, el("span", { class: "state " + s.state }, stateName(s)), " ", s.label, s.returncode !== null ? " · código " + s.returncode : ""),
        el("div", { class: "out" }, (s.lines && s.lines.length ? s.lines.join("\n") : emptyOutput(s.state))))));
      if (job.state === "running" || job.state === "queued") setTimeout(show, 500); else { watched.delete(jobId); done && done(job); }
    } catch (e) { out.textContent = e.message; done && done(); }
  }
  show();
}

// --- el recorrido -----------------------------------------------------------------------------------------------------------------------

async function loadGuide() {
  guide = await api("/api/guide");
  const box = document.getElementById("tab-guide");
  box.replaceChildren(el("div", { class: "panel" }, el("h3", {}, "Recorrido"),
    el("p", { class: "hint" }, "Capítulos de tarjetas, de lo simple a lo complejo. Cada tarjeta explica qué hace y por qué, muestra el comando real antes de correrlo, y dice qué mirar en el mapa.")));
  guide.chapters.forEach((ch, i) => {
    const det = el("details", { class: "chapter" }, el("summary", {}, ch.title));
    if (i === 0) det.open = true;
    for (const card of ch.cards) det.append(cardView(card));
    box.append(det);
  });
}

function cardView(card) {
  const inputs = {};
  const fields = el("div", { class: "form" });
  for (const [name, label, kind, def, options] of card.fields) {
    const input = kind === "choice" ? el("select", {}, options.map(o => el("option", { value: o }, o))) : el("input", { value: def });
    if (kind === "choice") input.value = def;
    inputs[name] = input;
    fields.append(el("label", {}, label, input));
  }
  const getParams = () => { const p = Object.assign({}, card.params); for (const [k, v] of Object.entries(inputs)) p[k] = v.value; return p; };
  const node = el("div", { class: "card" });
  const r = runner(card.action, getParams, { onDone: () => node.classList.add("done"), danger: card.action === "node" || card.action === "kill_two" || card.action === "down" });
  for (const input of Object.values(inputs)) input.addEventListener("change", () => r.preview());
  node.append(...[el("h4", {}, card.title), ...card.body.map(p => el("p", {}, p)), card.fields.length ? fields : null,
    el("div", { class: "watch" }, el("b", {}, "Qué mirar: "), card.watch), r].filter(Boolean));
  // la vista previa se pide cuando la tarjeta se ve, y otra vez al volver a ella (el líder puede haber cambiado)
  const io = new IntersectionObserver(entries => {
    if (entries.some(e => e.isIntersecting)) { shown.add(r); r.preview(); } else shown.delete(r);
  });
  io.observe(node);
  return node;
}

// --- el laboratorio ---------------------------------------------------------------------------------------------------------------------

const LAB_ACTIONS = [["kill", "Matar", true], ["stop", "Detener", false], ["start", "Levantar", false], ["pause", "Congelar", true],
  ["unpause", "Descongelar", false], ["isolate", "Aislar", true], ["heal", "Reconectar", false]];
// qué acciones tienen sentido según el estado de Docker del nodo
const LAB_FITS = { running: ["kill", "stop", "pause", "isolate"], isolated: ["heal", "kill", "stop"], paused: ["unpause", "kill"],
  exited: ["start"], created: ["start"], missing: [] };
let labSignature = "";

function labOpen(title, action, getParams, explain) {
  const box = document.getElementById("lab-runner");
  const r = runner(action, getParams);
  box.replaceChildren(el("div", { class: "panel" }, el("h3", {}, title), explain ? el("p", { class: "hint" }, explain) : null, r));  // el() salta los null
  r.preview();
  box.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

const EXPLAIN = {
  kill: "docker kill: el proceso muere de golpe; sus archivos quedan. Si es el líder, los demás eligen otro en 1 a 2 s.",
  stop: "SIGTERM: el nodo termina ordenadamente, con código 0.",
  start: "Un contenedor nuevo con la misma carpeta de datos: recupera su log y se pone al día.",
  pause: "docker pause congela el proceso: no ejecuta nada, pero no pierde nada.",
  unpause: "Lo despierta: si hubo un líder nuevo, ve el término mayor y pasa a seguidor.",
  isolate: "docker network disconnect: sin red, ni con sus vecinos ni con el host. Lo que hace se ve en sus eventos.",
  heal: "docker network connect con su misma dirección: vuelve y se pone al día.",
};

function renderLab() {
  const g = state.group;
  const via = document.getElementById("lab-via");
  const sig = g.deployed ? g.nodes.map(n => n.id + n.docker + (n.status ? n.status.role : "")).join() : "none";
  if (sig !== labSignature) {
    labSignature = sig;
    const current = via.value;
    via.replaceChildren(el("option", { value: "todos" }, "todos (el cliente busca al líder)"), ...(g.deployed ? g.nodes.map(n => el("option", { value: n.id }, "solo " + n.id)) : []));
    if (current) via.value = current;
    const box = document.getElementById("lab-nodes");
    if (!g.deployed) { box.replaceChildren(el("p", { class: "empty" }, "Sin grupo.")); return; }
    box.replaceChildren(...g.nodes.map(n => el("div", { class: "labnode" }, el("b", {}, n.id),
      el("span", { class: "st" }, (n.status ? roleName(n.status.role) + " · " : "") + dockerName(n.docker)),
      ...LAB_ACTIONS.filter(([op]) => (LAB_FITS[n.docker] || ["start"]).includes(op)).map(([op, label, danger]) => el("button", { class: danger ? "danger" : "secondary",
        onclick: () => labOpen(label + " " + n.id, "node", () => ({ op, node: n.id }), EXPLAIN[op]) }, label)),
      n.docker === "exited" || n.docker === "missing" ? "" : el("button", { class: "secondary", onclick: () => labOpen("dig a " + n.id, "dig", () => ({ node: n.id, name: document.getElementById("lab-qname").value, type: document.getElementById("lab-qtype").value }), "Pregunta por DNS a este nodo.") }, "dig"))));
  }
}

function setupLab() {
  const v = id => document.getElementById(id).value;
  document.getElementById("lab-write").addEventListener("click", () => labOpen("Escribir", "operation", () => ({
    kind: v("lab-kind"), zone: v("lab-zone"), name: v("lab-name"), type: v("lab-type"), rdata: v("lab-rdata"), via: v("lab-via") }),
  "Una escritura firmada. Por «todos», el cliente sigue al líder; por un nodo, se ve lo que contesta ese nodo."));
  document.getElementById("lab-dig").addEventListener("click", () => labOpen("dig a todos los nodos", "dig_all", () => ({ name: v("lab-qname"), type: v("lab-qtype") }),
    "Cada nodo responde desde su copia. La bandera aa dice que responde con autoridad."));
  document.getElementById("lab-load").addEventListener("click", () => labOpen("Carga DNS", "clients", () => ({ name: v("lab-qname"), clients: v("lab-clients"), seconds: v("lab-seconds") }),
    "Clientes simulados en paralelo: cuántas respuestas, con qué código, y la latencia de cada nodo."));
  document.getElementById("lab-op").addEventListener("click", () => labOpen("Qué pasó con una operación", "op_state", () => ({ id: v("lab-opid") }),
    "Cualquier nodo responde desde su tabla de deduplicación, que es estado replicado."));
}

// --- comandos y zona --------------------------------------------------------------------------------------------------------------------

let jobsSignature = "";
function renderJobs() {
  const sig = state.jobs.map(j => j.id + j.state).join();
  if (sig === jobsSignature) return;
  jobsSignature = sig;
  const box = document.getElementById("jobs");
  if (!state.jobs.length) { box.replaceChildren(el("p", { class: "empty" }, "Todavía no se corrió nada.")); return; }
  box.replaceChildren(...state.jobs.map(j => {
    const out = el("div", {});
    const det = el("details", { class: "job" }, el("summary", {}, el("span", { class: "state " + j.state }, j.state === "answered" ? "respondió que no" : j.state), j.label),
      ...j.steps.map(s => el("div", { class: "cmd" }, el("span", { class: "lbl" }, s.label + " · " + stateName(s) + (s.returncode !== null ? " · código " + s.returncode : "")), s.command)), out);
    det.addEventListener("toggle", () => { if (det.open) follow(j.id, out); });
    return det;
  }));
}

async function loadZone() {
  const view = document.getElementById("zone-view");
  try {
    const data = await api("/api/zone?name=" + encodeURIComponent(document.getElementById("zone-name").value));
    if (!data.zone) { view.replaceChildren(el("p", { class: "empty" }, "Ningún nodo tiene esa zona, o ninguno responde.")); return; }
    const z = data.zone;
    view.replaceChildren(el("p", { class: "hint" }, "Leída de " + data.node + " · versión " + z.version + " · régimen " + z.regime + " · hash " + String(z.hash).slice(0, 16) + "…"),
      el("table", { class: "zone" }, el("tr", {}, el("th", {}, "nombre"), el("th", {}, "tipo"), el("th", {}, "ttl"), el("th", {}, "datos")),
        ...(z.records || []).map(r => el("tr", {}, el("td", {}, r.name), el("td", {}, r.type), el("td", {}, r.ttl), el("td", {}, r.rdata.join(", "))))));
  } catch (e) { view.replaceChildren(el("p", { class: "error" }, e.message)); }
}

// --- arranque ---------------------------------------------------------------------------------------------------------------------------

document.querySelectorAll(".tabs button").forEach(b => b.addEventListener("click", () => {
  document.querySelectorAll(".tabs button").forEach(x => x.classList.toggle("active", x === b));
  document.querySelectorAll(".tab").forEach(t => t.classList.toggle("active", t.id === "tab-" + b.dataset.tab));
}));
document.getElementById("zone-load").addEventListener("click", loadZone);
setupLab();
{ // #lab, #jobs o #zone en la dirección abre esa pestaña
  const start = document.querySelector('.tabs button[data-tab="' + location.hash.slice(1) + '"]');
  if (start) start.click();
}
loadGuide().catch(e => { document.getElementById("tab-guide").textContent = "No pude cargar el recorrido: " + e.message; });
poll();
requestAnimationFrame(animate);
