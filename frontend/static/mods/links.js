/* Network: who owns, runs and meets a ship. A tab in the vessel file, and the page for a company or person. */
export const title = "Network";

const KIND = { vessel: "Ship", company: "Company", person: "Person", other: "Record" };
const EDGE = { owner: ["Ownership", "--act", []], manager: ["Management", "--good", []], operator: ["Management", "--good", []], meeting: ["Met at sea", "--warn", [2, 4]], identity: ["Earlier identity", "--ink2", [7, 4]], other: ["Other link", "--ink3", []] };
const ORDER = ["owner", "operator", "manager", "meeting", "identity", "other"];
const STATE = { former: "Former", undated: "Date unknown" };
const BASIS = { ais: ["inferred", "Our analysis"], wikidata: ["unknown", "Community-edited"] };
const calm = () => matchMedia("(prefers-reduced-motion: reduce)").matches;
const col = {}; const c = v => col[v] ??= getComputedStyle(document.documentElement).getPropertyValue(v).trim() || "#888";
const link = u => /^https?:\/\//.test(u || "") ? u : null;
const live = new Set();          // graphs on screen, so cleanup() can stop them

/* ---------------------------------------------------------------- layout: runs to rest before anything is drawn */
const radius = n => n.root ? 21 : n.cluster ? 20 : n.kind === "other" ? 11 : n.sanctioned ? 17 : 15;
function layout(nodes, edges, fresh) {
  const N = nodes.length, ix = new Map(nodes.map((n, i) => [n.id, i])), E = edges.map(e => [ix.get(e.a), ix.get(e.b)]).filter(e => e[0] != null && e[1] != null), deg = new Float32Array(N);
  E.forEach(([a, b]) => { deg[a]++; deg[b]++ });
  nodes.forEach((n, i) => { if (n.x == null) { const p = E.map(([a, b]) => a === i ? b : b === i ? a : -1).find(j => j >= 0 && nodes[j].x != null), q = nodes[p] || { x: 0, y: 0 }, t = i * 2.399963, r = p == null ? 24 * Math.sqrt(i) : 40 + 5 * Math.sqrt(i); n.x = q.x + r * Math.cos(t); n.y = q.y + r * Math.sin(t); n.fresh = true } });
  const vx = new Float32Array(N), vy = new Float32Array(N), steps = N > 160 ? 190 : 320;
  for (let s = 0; s < steps; s++) {
    const heat = 1 - s / steps, rep = 5200;
    for (let i = 0; i < N; i++) {
      const a = nodes[i]; vx[i] -= a.x * .012; vy[i] -= a.y * .016;
      for (let j = i + 1; j < N; j++) {
        const b = nodes[j]; let dx = a.x - b.x, dy = a.y - b.y, d2 = dx * dx + dy * dy; if (d2 > 250000) continue; if (d2 < 1) { dx = .5 + i % 3; dy = .5 + j % 3; d2 = 1 }
        const min = radius(a) + radius(b) + 26, d = Math.sqrt(d2), f = rep / d2 / d + (d < min ? (min - d) / d * .35 : 0); vx[i] += dx * f; vy[i] += dy * f; vx[j] -= dx * f; vy[j] -= dy * f;
      }
    }
    for (const [i, j] of E) { const a = nodes[i], b = nodes[j], dx = b.x - a.x, dy = b.y - a.y, d = Math.hypot(dx, dy) || 1, f = (d - 100 - 5 * Math.sqrt(Math.max(deg[i], deg[j]))) / d * .22, k = deg[i] / (deg[i] + deg[j]); vx[i] += dx * f * (1 - k); vy[i] += dy * f * (1 - k); vx[j] -= dx * f * k; vy[j] -= dy * f * k }
    for (let i = 0; i < N; i++) { const n = nodes[i], hold = n.pin ? 0 : fresh && !n.fresh ? .12 : 1, m = Math.hypot(vx[i], vy[i]), cap = 30 * heat + 1, q = m > cap ? cap / m : 1; n.x += vx[i] * q * hold; n.y += vy[i] * q * hold; vx[i] *= .6; vy[i] *= .6 }
  }
  nodes.forEach(n => delete n.fresh);
}

/* ---------------------------------------------------------------- shapes: kind is told by outline and icon, never by colour alone */
function outline(g, n, r) {
  g.beginPath();
  if (n.kind === "vessel") { g.moveTo(-r * 1.15, -r * .72); g.lineTo(r * .55, -r * .72); g.lineTo(r * 1.25, 0); g.lineTo(r * .55, r * .72); g.lineTo(-r * 1.15, r * .72); g.closePath() }
  else if (n.kind === "company") g.roundRect(-r * .92, -r * .92, r * 1.84, r * 1.84, 4);
  else if (n.kind === "person") g.arc(0, 0, r, 0, 7);
  else if (n.cluster) g.roundRect(-r * 1.25, -r * .72, r * 2.5, r * 1.44, r * .72);
  else { g.moveTo(-r * 1.2, 0); g.lineTo(0, -r * .95); g.lineTo(r * 1.2, 0); g.lineTo(0, r * .95); g.closePath() }
}
function icon(g, n, r) {
  g.save(); const s = r / 15; g.scale(s, s); g.lineWidth = 1.5; g.lineJoin = g.lineCap = "round"; g.beginPath();
  if (n.kind === "vessel") { g.moveTo(-8, 1); g.lineTo(9, 1); g.lineTo(6, 6); g.lineTo(-6, 6); g.closePath(); g.moveTo(-5, 1); g.lineTo(-5, -4); g.lineTo(1, -4); g.lineTo(3, 1); g.moveTo(-2, -4); g.lineTo(-2, -7) }
  else if (n.kind === "company") { g.rect(-6, -8, 7, 15); g.moveTo(1, -2); g.lineTo(6, -2); g.lineTo(6, 7); g.lineTo(-6, 7); for (const y of [-5, -1, 3]) { g.moveTo(-3.500, y); g.lineTo(-1.500, y) } }
  else if (n.kind === "person") { g.arc(0, -3.500, 3.500, 0, 7); g.moveTo(-6.500, 8); g.bezierCurveTo(-6, 0, 6, 0, 6.500, 8) }
  else if (!n.cluster) { g.moveTo(-3.500, -2); g.lineTo(3.500, -2); g.moveTo(-3.500, 2); g.lineTo(2, 2) }
  g.stroke(); g.restore();
}
const short = (s, n = 24) => s.length > n ? s.slice(0, n - 1).trimEnd() + "…" : s;

/* Several records often say the same thing about the same pair: draw one line per pair and kind of tie. */
function merged(edges) {
  const m = new Map();
  for (const e of edges) { const k = [e.a, e.b, EDGE[e.kind][0]].join("|"), o = m.get(k); if (!o) m.set(k, { ...e, roles: [e.role] }); else { if (!o.roles.includes(e.role)) o.roles.push(e.role); if (e.state === "current") o.state = "current" } }
  for (const e of m.values()) { e.roles.sort((a, b) => a.length - b.length); e.role = e.roles[0] + (e.roles.length > 1 ? ` +${e.roles.length - 1}` : "") }
  return [...m.values()];
}

/* ---------------------------------------------------------------- the interactive graph */
class Net {
  constructor(box, ctx, on) {
    Object.assign(this, { box, ctx, on, nodes: [], edges: [], k: 1, tx: 0, ty: 0, sel: null, hot: null, full: false, pts: new Map() });
    const cv = this.cv = document.createElement("canvas"); cv.setAttribute("role", "img"); cv.setAttribute("aria-label", "Network diagram. The same connections are listed as text below."); box.prepend(cv); this.g = cv.getContext("2d");
    this.tip = document.createElement("div"); this.tip.className = "tip2"; this.tip.hidden = true; box.append(this.tip);
    this.ro = new ResizeObserver(() => { const had = this.w > 0; this.size(); if (this.w && (!had || !this.touched)) this.fit(); else this.draw() }); this.ro.observe(box);
    cv.onpointerdown = e => this.down(e); cv.onpointermove = e => this.move(e); cv.onpointerup = cv.onpointercancel = e => this.up(e); cv.onpointerleave = () => { if (!this.pts.size) this.hover(null) };
    cv.ondblclick = e => { const n = this.at(e); if (n) this.on.act(n) };
    cv.addEventListener("wheel", e => { if (!this.full && !e.ctrlKey && !e.metaKey) return; e.preventDefault(); const [x, y] = this.xy(e); this.zoom(Math.exp(-e.deltaY * (e.ctrlKey ? .01 : .0016)), x, y) }, { passive: false });
    live.add(this);
  }
  size() { const r = this.box.getBoundingClientRect(), d = Math.min(2, devicePixelRatio || 1); this.w = r.width; this.h = r.height; this.d = d; this.cv.width = r.width * d; this.cv.height = r.height * d }
  set(nodes, edges) {
    const old = new Map(this.nodes.map(n => [n.id, n])), from = new Map(this.nodes.map(n => [n.id, [n.x, n.y]])), grown = old.size > 0;
    this.nodes = nodes.map(n => { const o = old.get(n.id); return o ? Object.assign(o, n, { root: o.root }) : { ...n } }); this.edges = edges = merged(edges);
    layout(this.nodes, edges, grown);
    this.near = new Map(this.nodes.map(n => [n.id, new Set([n.id])])); edges.forEach(e => { this.near.get(e.a)?.add(e.b); this.near.get(e.b)?.add(e.a) }); this.by = new Map(this.nodes.map(n => [n.id, n]));
    if (!this.w) this.size();
    if (!grown || calm()) return this.fit();
    /* grown graphs glide to their new resting place once, then stay still */
    const to = new Map(this.nodes.map(n => [n.id, [n.x, n.y]])), t0 = performance.now(); this.nodes.forEach(n => { if (!from.has(n.id)) { const p = [...this.near.get(n.id)].map(i => from.get(i)).find(Boolean); from.set(n.id, p || [0, 0]) } });
    const view = [this.k, this.tx, this.ty]; this.fit(true); const goal = [this.k, this.tx, this.ty];
    const step = t => { const q = Math.min(1, Math.max(0, (t - t0) / 420)), e = 1 - (1 - q) ** 3; this.nodes.forEach(n => { const a = from.get(n.id), b = to.get(n.id); n.x = a[0] + (b[0] - a[0]) * e; n.y = a[1] + (b[1] - a[1]) * e }); [this.k, this.tx, this.ty] = view.map((v, i) => v + (goal[i] - v) * e); this.draw(true); if (q < 1 && live.has(this)) this.raf = requestAnimationFrame(step) };
    cancelAnimationFrame(this.raf); this.raf = requestAnimationFrame(step);
  }
  fit(quiet) {
    if (!this.nodes.length || !this.w) return; const xs = this.nodes.map(n => n.x), ys = this.nodes.map(n => n.y), a = Math.min(...xs) - 60, b = Math.max(...xs) + 60, t = Math.min(...ys) - 50, u = Math.max(...ys) + 46;
    this.k = Math.min(this.full ? 1.8 : 1.35, this.w / (b - a), this.h / (u - t)); this.tx = this.w / 2 - this.k * (a + b) / 2; this.ty = this.h / 2 - this.k * (t + u) / 2; this.touched = false; if (!quiet) this.draw();
  }
  zoom(f, x = this.w / 2, y = this.h / 2) { const k = Math.min(4, Math.max(.12, this.k * f)); f = k / this.k; this.tx = x - (x - this.tx) * f; this.ty = y - (y - this.ty) * f; this.k = k; this.touched = true; this.draw() }
  xy(e) { const r = this.cv.getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top] }
  at(e) { const [x, y] = this.xy(e), wx = (x - this.tx) / this.k, wy = (y - this.ty) / this.k, slack = 6 / this.k; let hit = null, best = 1e9; for (const n of this.nodes) { const d = Math.hypot(n.x - wx, n.y - wy); if (d < radius(n) * 1.2 + slack && d < best) { best = d; hit = n } } return hit }
  down(e) { this.cv.setPointerCapture(e.pointerId); this.pts.set(e.pointerId, this.xy(e)); this.from = this.xy(e); this.moved = false; this.grab = this.pts.size === 1 ? this.at(e) : null; this.tip.hidden = true }
  move(e) {
    const p = this.xy(e), o = this.pts.get(e.pointerId); if (!o) return this.hover(this.at(e), p);
    if (this.pts.size === 2) { const other = [...this.pts].find(([i]) => i !== e.pointerId)[1], was = Math.hypot(o[0] - other[0], o[1] - other[1]), is = Math.hypot(p[0] - other[0], p[1] - other[1]); this.moved = true; this.pts.set(e.pointerId, p); if (was > 5) this.zoom(is / was, (p[0] + other[0]) / 2, (p[1] + other[1]) / 2); return }
    if (!this.moved && Math.hypot(p[0] - this.from[0], p[1] - this.from[1]) < 5) return;
    this.moved = this.touched = true; this.pts.set(e.pointerId, p); const dx = p[0] - o[0], dy = p[1] - o[1];
    if (this.grab) { this.grab.x += dx / this.k; this.grab.y += dy / this.k; this.grab.pin = true } else { this.tx += dx; this.ty += dy } this.draw();
  }
  up(e) { if (!this.pts.delete(e.pointerId)) return; if (!this.moved && e.type === "pointerup" && !this.pts.size) this.pick(this.grab); if (!this.pts.size) this.grab = null }
  pick(n) { this.sel = n?.id ?? null; this.draw(); this.on.pick(n) }
  hover(n, p) {
    this.cv.style.cursor = n ? "pointer" : "grab";
    if (n && p) { this.tip.hidden = false; this.tip.innerHTML = this.on.tip(n); const w = this.tip.offsetWidth; this.tip.style.left = Math.min(this.w - w - 6, Math.max(6, p[0] - w / 2)) + "px"; const h = this.tip.offsetHeight; this.tip.style.top = (p[1] - h - 16 < 4 ? p[1] + 20 : p[1] - h - 16) + "px" } else this.tip.hidden = true;
    if (this.hot !== (n?.id ?? null)) { this.hot = n?.id ?? null; this.draw() }
  }
  draw(now) { if (now) return this.paint(this.g, this.w, this.h, this.d); if (this.queued) return; this.queued = true; requestAnimationFrame(() => { this.queued = false; if (live.has(this)) this.paint(this.g, this.w, this.h, this.d) }) }
  paint(g, w, h, d, back) {
    const { k, tx, ty } = this, lit = this.near?.get(this.hot ?? this.sel), T0 = k >= .42, X = n => n.x * k + tx, Y = n => n.y * k + ty;
    g.setTransform(d, 0, 0, d, 0, 0); back ? (g.fillStyle = c("--bg"), g.fillRect(0, 0, w, h)) : g.clearRect(0, 0, w, h);
    const off = n => X(n) < -80 || X(n) > w + 80 || Y(n) < -60 || Y(n) > h + 60, boxes = [], clash = (x, y, a, b) => boxes.some(q => x < q[0] + q[2] && x + a > q[0] && y < q[1] + q[3] && y + b > q[1]);
    for (const n of this.nodes) { const r = radius(n) * k * 1.1; boxes.push([X(n) - r, Y(n) - r, 2 * r, 2 * r]) }
    /* lines first; parallel ones between the same two parties bow apart */
    const twins = new Map(), focus = this.hot ?? this.sel, labels = [];
    for (const e of this.edges) {
      const a = this.by.get(e.a), b = this.by.get(e.b); if (!a || !b) continue; const key = a.id < b.id ? a.id + b.id : b.id + a.id, i = twins.get(key) || 0; twins.set(key, i + 1); if (off(a) && off(b)) continue;
      const on = focus && (e.a === focus || e.b === focus), x1 = X(a), y1 = Y(a), x2 = X(b), y2 = Y(b), L = Math.hypot(x2 - x1, y2 - y1) || 1, bow = (i ? (i + 1 >> 1) * (i % 2 ? 1 : -1) * 22 : 0) * k * (a.id < b.id ? 1 : -1), mx = (x1 + x2) / 2 - (y2 - y1) / L * bow, my = (y1 + y2) / 2 + (x2 - x1) / L * bow;
      g.globalAlpha = lit ? on ? 1 : .1 : e.state === "former" ? .45 : e.kind === "other" ? .5 : .8; g.strokeStyle = g.fillStyle = c(EDGE[e.kind][1]); g.lineWidth = on ? 2.4 : e.kind === "owner" ? 1.8 : 1.2; g.setLineDash(e.state === "former" ? [5, 5] : EDGE[e.kind][2]);
      g.beginPath(); g.moveTo(x1, y1); g.quadraticCurveTo(mx, my, x2, y2); g.stroke(); g.setLineDash([]);
      if (["owner", "manager", "operator"].includes(e.kind) && k > .3) { const t = Math.atan2(y2 - my, x2 - mx), r = (radius(b) * 1.2 + 3) * k, ax = x2 - Math.cos(t) * r, ay = y2 - Math.sin(t) * r; g.beginPath(); g.moveTo(ax, ay); g.lineTo(ax - 8 * Math.cos(t - .4), ay - 8 * Math.sin(t - .4)); g.lineTo(ax - 8 * Math.cos(t + .4), ay - 8 * Math.sin(t + .4)); g.fill() }
      if (e.kind !== "identity" && (on || !lit && T0 && (this.nodes.length < 45 || k > 1.3) && (a.root || b.root || k > .9))) labels.push([on ? 0 : 1, e, .25 * x1 + .5 * mx + .25 * x2, .25 * y1 + .5 * my + .25 * y2]);
    }
    for (const n of this.nodes) {
      if (off(n)) continue; const r = radius(n), dim = lit && !lit.has(n.id); g.globalAlpha = dim ? .18 : 1; g.save(); g.translate(X(n), Y(n)); g.scale(k, k);
      if (n.id === this.sel || n.root) { outline(g, n, r + 5); g.strokeStyle = n.id === this.sel ? c("--act") : c("--ink"); g.lineWidth = 1.6; g.stroke() }
      if (n.cluster) for (const s of [6, 3]) { g.save(); g.translate(s, -s); outline(g, n, r); g.fillStyle = c("--s2"); g.fill(); g.strokeStyle = c("--ink3"); g.lineWidth = 1; g.stroke(); g.restore() }
      outline(g, n, r); const solid = n.sanctioned && n.kind !== "vessel"; g.fillStyle = solid ? c("--crit") : n.sanctioned ? "#3a1418" : c(n.root ? "--s3" : "--s2"); g.fill(); g.strokeStyle = solid ? "#ffb3b3" : n.sanctioned ? c("--crit") : n.kind === "other" ? c("--ink3") : c("--ink2"); g.lineWidth = n.sanctioned ? 2 : 1.4; g.setLineDash(n.kind === "other" && !n.cluster ? [3, 3] : []); g.stroke(); g.setLineDash([]);
      if (n.cluster) { g.fillStyle = c("--ink"); g.font = "600 13px Plex, sans-serif"; g.textAlign = "center"; g.textBaseline = "middle"; g.fillText("+" + n.cluster, 0, .5) } else { g.strokeStyle = solid ? "#1c0506" : n.sanctioned ? "#ffb3b3" : c("--ink"); icon(g, n, r) }
      if (n.sanctioned) { g.translate(r * .95, -r * .95); g.beginPath(); g.moveTo(0, -8); g.lineTo(8, 6); g.lineTo(-8, 6); g.closePath(); g.fillStyle = "#fff"; g.strokeStyle = "#1c0506"; g.lineWidth = 1.4; g.lineJoin = "round"; g.fill(); g.stroke(); g.fillStyle = "#1c0506"; g.fillRect(-.9, -3, 1.8, 5); g.fillRect(-.9, 3, 1.8, 1.8) }
      g.restore();
    }
    /* names, most important first, skipping any that would overlap */
    g.textAlign = "center"; g.textBaseline = "top"; const fs = Math.max(10.500, Math.min(13, 12 * Math.sqrt(k)));
    const rank = n => n.id === focus ? 0 : n.root ? 1 : n.kind === "company" || n.kind === "person" ? n.sanctioned ? 2 : 3 : lit?.has(n.id) ? 4 : n.sanctioned ? 5 : 6;
    for (const n of [...this.nodes].sort((a, b) => rank(a) - rank(b))) {
      if (off(n) || lit && !lit.has(n.id) || (!T0 && rank(n) > 3 && !lit)) continue; g.globalAlpha = 1; g.font = `${n.root ? 600 : 500} ${fs}px Plex, sans-serif`;
      const s = short(n.cluster ? "more ships" : n.name, n.id === focus ? 44 : 22), m = g.measureText(s).width, R = radius(n) * 1.25 * k, gap = (radius(n) * (n.kind === "company" ? .95 : .8) + 5) * k + 2;
      const spots = [[X(n), Y(n) + gap], [X(n), Y(n) - gap - fs - 5 * k], [X(n) + R + m / 2 + 4, Y(n) - fs / 2], [X(n) - R - m / 2 - 4, Y(n) - fs / 2]], free = spots.find(([x, y]) => x - m / 2 > 3 && x + m / 2 < w - 3 && !clash(x - m / 2 - 2, y, m + 4, fs + 2));
      if (!free && rank(n) > 3) continue; let [x, y] = free || spots[0]; if (!free && X(n) > 0 && X(n) < w) x = Math.min(w - m / 2 - 4, Math.max(m / 2 + 4, x)); boxes.push([x - m / 2 - 2, y, m + 4, fs + 2]);
      g.lineWidth = 3.5; g.strokeStyle = c("--bg"); g.lineJoin = "round"; g.strokeText(s, x, y); g.fillStyle = n.sanctioned ? "#ff9d9d" : n.root || n.id === focus ? c("--ink") : c("--ink2"); g.fillText(s, x, y);
    }
    g.textBaseline = "middle"; g.font = "500 10.500px Plex, sans-serif";
    for (const [, e, x, y] of labels.sort((a, b) => a[0] - b[0])) { const s = short((e.state === "former" && !/former|earlier|before/i.test(e.role) ? "Former " + e.role.toLowerCase() : e.role), 30), m = g.measureText(s).width + 8; if (clash(x - m / 2, y - 7, m, 14)) continue; boxes.push([x - m / 2, y - 7, m, 14]); g.globalAlpha = .92; g.fillStyle = c("--bg"); g.beginPath(); g.roundRect(x - m / 2, y - 7, m, 14, 3); g.fill(); g.globalAlpha = 1; g.fillStyle = c(EDGE[e.kind][1]); g.fillText(s, x, y + .5) }
    g.globalAlpha = 1;
  }
  png(name, foot) {
    const W = Math.max(1400, this.w * 1.6), H = 900, cv = document.createElement("canvas"), g = cv.getContext("2d"), keep = [this.k, this.tx, this.ty, this.w, this.h, this.sel, this.hot, this.touched]; cv.width = W * 2; cv.height = (H + 96) * 2;
    [this.w, this.h, this.sel, this.hot] = [W, H, null, null]; this.fit(true); this.ty += 46; this.paint(g, W, H + 96, 2, true); [this.k, this.tx, this.ty, this.w, this.h, this.sel, this.hot, this.touched] = keep;
    g.setTransform(2, 0, 0, 2, 0, 0); g.textAlign = "left"; g.textBaseline = "alphabetic"; g.fillStyle = c("--ink"); g.font = "600 20px Plex, sans-serif"; g.fillText(name, 24, 36); g.fillStyle = c("--ink2"); g.font = "400 12px Plex, sans-serif"; g.fillText("Red with a warning sign: on a sanctions list. Hull: ship. Square: company. Circle: person. Dashed line: former.", 24, 56); g.fillText(foot, 24, H + 78);
    cv.toBlob(b => { if (!b) return this.ctx.toast("The image could not be made"); const a = document.createElement("a"); a.href = URL.createObjectURL(b); a.download = `network-${name.replace(/[^\w-]+/g, "-").slice(0, 60)}.png`; a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 5e3) }, "image/png");
  }
  stop() { live.delete(this); this.ro.disconnect(); cancelAnimationFrame(this.raf); this.cv.remove(); this.tip.remove() }
}

/* ---------------------------------------------------------------- toolbar, details and full screen around one graph */
function board(host, data, ctx, name) {
  const { esc, flag } = ctx, el = document.createElement("div"); el.className = "net";
  const legend = [...new Set(data.edges.map(e => EDGE[e.kind][0]))].map(l => { const [, v, d] = Object.values(EDGE).find(x => x[0] === l); return `<span><svg width="20" height="6" aria-hidden="true"><line x2="20" y1="3" y2="3" stroke="var(${v})" stroke-width="2" ${d.length ? `stroke-dasharray="${d}"` : ""}/></svg>${l}</span>` }).join("") + (data.edges.some(e => e.state === "former") ? `<span><svg width="20" height="6" aria-hidden="true"><line x2="20" y1="3" y2="3" stroke="var(--ink2)" stroke-width="2" stroke-dasharray="5 4"/></svg>Former</span>` : "") + (data.nodes.some(n => n.sanctioned) ? `<span class="bad"><b aria-hidden="true">!</b>Sanctioned</span>` : "");
  el.innerHTML = `<div class="bar2"><div class="zoom"><button data-z="1.35" aria-label="Zoom in" title="Zoom in">+</button><button data-z=".74" aria-label="Zoom out" title="Zoom out">−</button><button data-fit title="Show everything">Fit</button></div><span class="grow"></span><button data-png title="Save as an image">Save image</button><button data-full>Full screen</button></div><div class="stage"></div><div class="lg">${legend}</div><div class="info" aria-live="polite"><p class="dim sm">Select a party for details. Double-click to open it.</p></div>`;
  host.append(el); const nodes = new Map(data.nodes.map(n => [n.id, n])), edges = new Map(data.edges.map(e => [key(e), e])), info = el.querySelector(".info");
  function key(e) { return [e.a, e.b, e.kind, e.role, e.source].join("|") }
  const roles = n => [...edges.values()].filter(e => e.a === n.id || e.b === n.id);
  const act = n => { if (n.cluster) expand(n); else if (n.mmsi && !n.root) { closeFull(); ctx.open(n.mmsi, true) } else if (n.kind !== "other" && !n.root && !n.id.startsWith("wd:") && !n.id.startsWith("mmsi:")) { closeFull(); ctx.show("entity", n.id) } };
  const net = new Net(el.querySelector(".stage"), ctx, {
    act, tip: n => `<b>${esc(n.name)}</b><br>${n.sanctioned ? `<span class="bad">On a sanctions list</span><br>` : ""}${n.cluster ? "Select to show them" : esc([KIND[n.kind], n.country && flag(n.country)].filter(Boolean).join(", "))}${n.risk != null ? `, risk ${n.risk}` : ""}`,
    pick: n => {
      if (!n) { info.innerHTML = `<p class="dim sm">Select a party for details. Double-click to open it.</p>`; return } if (n.cluster) return expand(n);
      const rs = roles(n), can = n.kind !== "other" && !/^(wd|name|mmsi):/.test(n.id), full = n.done || n.root;
      info.innerHTML = `<div class="who"><b>${esc(n.name)}</b> <span class="tag">${n.note ? esc(n.note) : KIND[n.kind]}</span>${n.sanctioned ? ` <span class="tag bad">Sanctioned</span>` : ""}${n.risk != null ? " " + ctx.pip(n.risk) : ""}</div><ul>${rs.slice(0, 5).map(e => { const o = nodes.get(e.a === n.id ? e.b : e.a); return `<li>${esc(e.role)}${o ? `: ${esc(o.name)}` : ""} <span class="dim">${esc(when(e))}</span></li>` }).join("")}${rs.length > 5 ? `<li class="dim">and ${rs.length - 5} more</li>` : ""}</ul>
       <div class="btn-row">${n.mmsi && !n.root ? `<button data-open>Open ship</button>` : ""}${can && !n.root && !n.mmsi ? `<button data-open>Open record</button>` : ""}${can && !full ? `<button data-more>Show its links</button>` : ""}${link(n.url) ? `<a href="${esc(n.url)}" target="_blank" rel="noopener noreferrer">Source</a>` : ""}</div>`;
      info.querySelector("[data-open]")?.addEventListener("click", () => act(n)); info.querySelector("[data-more]")?.addEventListener("click", e => { e.target.disabled = true; expand(n) });
    } });
  async function expand(n) {
    try {
      const r = await ctx.api(`/links/entity/${encodeURIComponent(n.party || n.id)}`); if (ctx.signal?.aborted || !live.has(net)) return; const had = nodes.size;
      n.done = true; if (n.cluster) { const o = nodes.get(n.party); if (o) o.done = true; nodes.delete(n.id); for (const [k, e] of edges) if (e.b === n.id) edges.delete(k) }
      for (const x of r.graph.nodes) if (!nodes.has(x.id) && !(x.cluster && nodes.has(x.party))) { if (nodes.size >= 400) { ctx.toast("The diagram is full. Open the record to see everything."); break } nodes.set(x.id, x) }
      for (const e of r.graph.edges) if (nodes.has(e.a) && nodes.has(e.b)) edges.set(key(e), e);
      net.set([...nodes.values()], [...edges.values()]); const m = net.by.get(n.id); if (m) m.done = true; net.pick(m || net.by.get(n.party)); if (nodes.size <= had && !n.cluster) ctx.toast("No further links on record");
    } catch (e) { if (e.name !== "AbortError") { ctx.toast(e.message); info.querySelector("[data-more]")?.removeAttribute("disabled") } }
  }
  let dlg; function closeFull() { dlg?.close() }
  el.onclick = e => {
    const b = e.target.closest("button"); if (!b) return; const d = b.dataset;
    if (d.z) net.zoom(+d.z); else if ("fit" in d) net.fit(); else if ("png" in d) net.png(name, `Maritime Awareness, ${ctx.utc(Date.now() / 1000 | 0)}. Published records can be out of date. Leads, not proof.`);
    else if ("full" in d) {
      if (dlg) return closeFull(); dlg = document.createElement("dialog"); dlg.className = "m-links m-links-full"; dlg.setAttribute("aria-label", `Network of ${name}`); document.body.append(dlg); const mark = document.createComment(""); el.before(mark); dlg.append(el); net.full = true; b.textContent = "Close"; dlg.showModal(); net.touched = false;
      dlg.onclose = () => { net.full = false; if (mark.isConnected) mark.replaceWith(el); b.textContent = "Full screen"; net.touched = false; dlg.remove(); dlg = null; b.focus() };
    }
  };
  net.done = () => { closeFull(); net.stop() }; net.set([...nodes.values()], [...edges.values()]); return net;
}

/* ---------------------------------------------------------------- text */
const when = e => e.kind === "meeting" ? e.start === e.end ? e.start : `${e.start} to ${e.end}` : e.kind === "identity" ? e.end ? `until ${e.end}` : "" : e.seen ? `at inspection ${e.seen}` : [e.start && `since ${e.start}`, e.end && `until ${e.end}`].filter(Boolean).join(", ");
const basis = e => { const [k, l] = BASIS[e.source] || ["reported", "Reported"]; return `<span class="tag ${k}">${l}</span>` };
const wait = `<div class="skel"><span class="skeleton"></span><span class="skeleton"></span><span class="skeleton"></span></div>`;
function connections(data, root, ctx) {
  const { esc, flag } = ctx, by = new Map(data.nodes.map(n => [n.id, n])), mine = data.edges.filter(e => e.a === root || e.b === root).sort((a, b) => ORDER.indexOf(a.kind) - ORDER.indexOf(b.kind) || (a.state === "former") - (b.state === "former"));
  const HEAD = { owner: "Ownership", operator: "Management and operation", manager: "Management and operation", meeting: "Met at sea", identity: "Earlier identities", other: "Other links" }; let last = "", out = "";
  const rows = new Map(); for (const e of mine) { const o = e.a === root ? e.b : e.a, k = HEAD[e.kind] + o; rows.has(k) ? rows.get(k).es.push(e) : rows.set(k, { h: HEAD[e.kind], n: by.get(o), es: [e] }) }
  for (const { h, n, es } of rows.values()) {
    if (!n) continue; if (h !== last) out += `${last ? "</ul>" : ""}<h3>${last = h}</h3><ul class="cons">`;
    const go = n.mmsi ? `data-v="${n.mmsi}"` : n.kind !== "other" && !/^(wd|name|mmsi):/.test(n.id) ? `data-e="${esc(n.id)}"` : "";
    out += `<li${es.every(e => e.state === "former") ? ' class="old"' : ""}><div>${go ? `<button class="link" ${go}>${esc(n.name)}</button>` : esc(n.name)}${n.sanctioned ? ` <span class="tag bad">Sanctioned</span>` : ""}${n.country ? ` <span class="dim">${esc(flag(n.country))}</span>` : ""}</div>${es.map(e => `<div class="sm">${esc([e.role, STATE[e.state] && !(e.state === "former" && /former|earlier|before/i.test(e.role)) ? STATE[e.state].toLowerCase() : "", when(e)].filter(Boolean).join(", "))} ${basis(e)}${e.source === "ais" ? "" : ` <span class="dim">${esc(e.source_name)}</span>`}</div>`).join("")}</li>`;
  }
  return out ? out + "</ul>" : "";
}
function facts(d, ctx) {
  const { esc, num, row } = ctx, f = d.facts; if (d.facts_state === "error") return `<p class="dim sm">Wikidata did not answer. Published lists are shown above. <button class="link" data-retry>Try again</button></p>`;
  if (d.facts_state === "pending") return `<p class="dim sm">Asking Wikidata about this ship.</p>`; if (!f) return "";
  const names = k => (f[k] || []).filter(x => !x.end).map(x => x.name).join(", "), img = link(f.image);
  return `<h3>From Wikidata</h3>${img ? `<figure><img src="${esc(img)}" alt="Photograph of this ship from Wikimedia Commons" loading="lazy" referrerpolicy="no-referrer"><figcaption class="sm"><a href="${esc(f.image_page)}" target="_blank" rel="noopener noreferrer">Photo credit and licence</a></figcaption></figure>` : ""}<dl class="kv">${row("Owner", esc(names("owner")))}${row("Operator", esc(names("operator")))}${row("Builder", esc(names("builder")))}${row("Gross tonnage", f.gross ? num(f.gross) : null)}</dl><p class="sm"><span class="tag unknown">Community-edited</span> <a href="https://www.wikidata.org/wiki/${esc(f.item)}" target="_blank" rel="noopener noreferrer">Wikidata (CC0)</a> <span class="dim">Anyone can edit this. Confirm before relying on it.</span></p>`;
}
const currency = (i, ctx) => i?.oldest ? `<p class="dim sm foot">Published records: ${ctx.num(i.ships)} ships and ${ctx.num(i.parties)} companies, organisations and people, from ${i.sources.length} official and research lists. Last fetched ${ctx.utc(i.checked)}, oldest list dated ${ctx.utc(i.oldest).slice(0, 10)}. Entity data by OpenSanctions (CC BY-NC 4.0).</p>` : `<p class="dim sm foot">Ownership records have not been loaded yet. They are fetched once a day.</p>`;
function wire(el, ctx) { el.addEventListener("click", e => { const b = e.target.closest("[data-v],[data-e]"); if (!b || !el.contains(b)) return; e.stopPropagation(); b.dataset.v ? ctx.open(+b.dataset.v, true) : ctx.show("entity", b.dataset.e) }) }

/* ---------------------------------------------------------------- vessel file tab */
let current = null;
export async function render(el, v, ctx) {
  const root = document.createElement("div"); root.className = "m-links"; el.replaceChildren(root); wire(root, ctx); let depth = 2;
  async function load(lookup) {
    if (!lookup) { current?.done(); current = null; root.innerHTML = wait } let d;
    try { d = await ctx.api(`/links/${v.mmsi}?depth=${depth}${lookup ? "&lookup=true" : ""}`) } catch (e) { if (ctx.signal.aborted) return; if (!lookup) { root.innerHTML = `<p class="empty">The network could not be loaded: ${ctx.esc(e.message)}. <button class="link" data-again>Try again</button></p>`; root.querySelector("[data-again]").onclick = () => load() } return }
    if (ctx.signal.aborted) return; const { esc } = ctx, x = d.exposure, lone = d.nodes.length < 2, pend = d.facts_state === "pending";
    if (lookup && !d.facts) { const w = root.querySelector(".wiki"); if (w) { w.innerHTML = facts(d, ctx); retry() } return }
    current?.done(); current = null;
    root.innerHTML = `${x ? `<div class="flagged"><b>Linked to a sanctioned party</b><p>${esc(x.reason)}</p><p class="sm dim">The ship itself is not on a sanctions list we hold. Ownership changes hands, so check the current papers.${link(x.url) ? ` <a href="${esc(x.url)}" target="_blank" rel="noopener noreferrer">Source on this party</a>` : ""}</p></div>` : ""}
     ${d.match === "imo?" ? `<div class="soft"><b>Records left out</b><p class="sm">This ship sends the IMO number of a listed ship it does not look like, most likely a wrong number. That ship's owners and listings are not shown here.</p></div>` : ""}
     ${d.match === "mmsi" ? `<div class="soft"><b>Unconfirmed match</b><p class="sm">This ship broadcasts no valid IMO number. The published record was found by MMSI alone, and MMSIs are reassigned, so it may describe another ship.</p></div>` : ""}
     ${lone ? `<div class="empty0"><p>No published owner, manager or meeting on record for this ship.</p><p class="dim sm">This is normal. The free lists cover ships under sanctions or detained in port, not the whole world fleet, so a gap here says nothing about the ship.</p></div>` : `<div class="btn-row steps" role="group" aria-label="How far to follow links">${[1, 2, 3].map(n => `<button data-d="${n}" aria-pressed="${n === depth}">${n} step${n > 1 ? "s" : ""}</button>`).join("")}</div><div class="here"></div>${d.truncated ? `<p class="dim sm">Only the first ${d.nodes.length} parties are drawn. Choose fewer steps, or open a party for its full list.</p>` : ""}${connections(d, d.root, ctx)}`}
     <div class="wiki">${facts(d, ctx)}</div>${currency(d.info, ctx)}`;
    root.querySelectorAll("[data-d]").forEach(b => b.onclick = () => { depth = +b.dataset.d; load() }); retry(); const im = root.querySelector("figure img"); if (im) im.onerror = () => im.remove();
    if (!lone) current = board(root.querySelector(".here"), d, ctx, v.name || `MMSI ${v.mmsi}`); if (pend && !lookup) load(true);
  }
  const retry = () => { const b = root.querySelector("[data-retry]"); if (b) b.onclick = () => { b.disabled = true; load(true) } };
  await load();
}
export function cleanup() { current?.done(); current = null }

/* ---------------------------------------------------------------- company, person and search panel */
let page = null;
export async function panel(el, ctx, arg = ctx.arg) {
  page?.done(); page = null; const root = document.createElement("div"); root.className = "m-links"; el.replaceChildren(root); wire(root, ctx); const { esc, flag, num } = ctx;
  root.innerHTML = `<form role="search"><input type="search" name="q" placeholder="Find a company, sanctioned person or ship" aria-label="Find a company, sanctioned person or ship" autocomplete="off" maxlength="80"></form><div class="hits" aria-live="polite"></div><div class="page"></div>`;
  const hits = root.querySelector(".hits"), body = root.querySelector(".page"), q = root.querySelector("input"); let t, turn = 0; root.querySelector("form").onsubmit = e => { e.preventDefault(); find() };
  const find = async () => {
    const s = q.value.trim(), me = ++turn; if (s.length < 2) { hits.innerHTML = ""; body.hidden = false; return }
    try { const r = await ctx.api(`/links/search?q=${encodeURIComponent(s)}`); if (me !== turn || !root.isConnected) return; body.hidden = true; hits.innerHTML = r.length ? `<ul class="cons">${r.map(x => `<li><div><button class="link" data-e="${esc(x.id)}">${esc(x.name)}</button>${x.sanctioned ? ` <span class="tag bad">Sanctioned</span>` : ""}</div><div class="sm dim">${esc([KIND[x.kind], x.country && flag(x.country), x.kind === "vessel" ? x.imo && `IMO ${x.imo}` : x.ships && `${num(x.ships)} ship${x.ships > 1 ? "s" : ""} on record`].filter(Boolean).join(", "))}</div></li>`).join("")}</ul>` : `<p class="empty">Nothing on record matches. The lists cover sanctioned parties and ships detained in port.</p>` } catch (e) { if (me === turn) hits.innerHTML = `<p class="empty">Search failed: ${esc(e.message)}</p>` }
  };
  q.oninput = () => { clearTimeout(t); t = setTimeout(find, 250) };
  if (!arg) { body.innerHTML = `<p class="empty">Search for a company to see its fleet, who owns it and why it is listed. You can also open one from the Network tab of any ship.</p>`; return }
  body.innerHTML = wait; let d; try { d = await ctx.api(`/links/entity/${encodeURIComponent(arg)}`) } catch (e) { if (!ctx.signal?.aborted && root.isConnected) body.innerHTML = `<p class="empty">${esc(e.message)}</p>`; return }
  if (!root.isConnected) return; const n = d.node, seen = d.fleet.filter(f => f.ts), x = n.extra || {}, LIMIT = 60;
  const ship = f => `<tr><td class="t">${f.mmsi ? `<button class="link" data-v="${f.mmsi}">${esc(f.name)}</button>` : `<button class="link" data-e="${esc(f.id)}">${esc(f.name)}</button>`}${f.sanctioned ? ` <span class="tag bad">Sanctioned</span>` : ""}<div class="sm dim">${esc(f.role)}${f.state === "former" ? ", former" : f.state === "undated" ? ", date unknown" : ""}${f.seen ? `, at inspection ${esc(f.seen)}` : f.since ? `, since ${esc(f.since)}` : ""}</div></td><td>${f.ts ? `${ctx.ago(f.ts)}<div class="sm dim">${ctx.pos(f.lat, f.lon)}</div>` : `<span class="dim">Not heard</span>`}</td><td class="n">${f.risk != null ? ctx.pip(f.risk) : ""}</td></tr>`;
  body.innerHTML = `<h2 class="nm">${esc(n.name)}</h2><p class="dim">${esc([KIND[n.kind], n.country && flag(n.country), n.imo && `IMO ${n.imo}`, x.type, x.built && `built ${x.built}`, x.gross && `${num(+x.gross)} GT`].filter(Boolean).join(", "))}</p>
   ${n.sanctioned ? `<div class="flagged"><b>Sanctioned by ${esc(d.authorities)}</b></div>` : `<p class="sm dim">Not on a sanctions list we hold.${n.kind === "vessel" ? "" : " It appears here because a published record ties it to a ship."}</p>`}
   ${n.mmsi ? `<div class="btn-row"><button data-v="${n.mmsi}">Open ship on the map</button></div>` : ""}<div class="here"></div>
   ${d.listings.length ? `<h3>Listings</h3>${d.listings.map(l => `<div class="card listing"><b>${esc(l.program || l.source)}</b>${l.ended ? ` <span class="tag">Ended ${esc(l.end)}</span>` : ""}<div class="sm dim">${esc([l.authority, l.start && `from ${l.start}`].filter(Boolean).join(", "))}</div>${l.reason ? `<p class="sm">${esc(l.reason)}</p>` : ""}<div class="sm">${link(l.url) ? `<a href="${esc(l.url)}" target="_blank" rel="noopener noreferrer">${esc(l.source)}</a>` : esc(l.source)}</div></div>`).join("")}` : ""}
   ${n.note ? `<h3>What the source says</h3><p class="sm quote">${esc(n.note)}</p>` : ""}
   ${d.fleet.length ? `<h3>Ships on record: ${num(d.fleet.length)}${seen.length ? `, ${num(seen.length)} heard in the last day` : ""}</h3><div class="tbl"><table><thead><tr><th>Ship and role</th><th>Last heard</th><th class="n">Risk</th></tr></thead><tbody>${d.fleet.slice(0, LIMIT).map(ship).join("")}</tbody></table></div>${d.fleet.length > LIMIT ? `<button data-all>Show all ${num(d.fleet.length)}</button>` : ""}` : ""}
   ${connections({ nodes: d.graph.nodes, edges: n.kind === "vessel" ? d.graph.edges : d.graph.edges.filter(e => d.graph.nodes.find(q => q.id === (e.a === d.graph.root ? e.b : e.a))?.kind !== "vessel") }, d.graph.root, ctx)}
   <p class="sm">${link(n.url) ? `<a href="${esc(n.url)}" target="_blank" rel="noopener noreferrer">Original source</a>` : ""} ${link(d.node.os_url) ? `<a href="${esc(d.node.os_url)}" target="_blank" rel="noopener noreferrer">OpenSanctions record</a>` : ""}</p>${currency(d.info, ctx)}`;
  body.querySelector("[data-all]")?.addEventListener("click", e => { body.querySelector("tbody").insertAdjacentHTML("beforeend", d.fleet.slice(LIMIT).map(ship).join("")); e.target.remove() });
  if (d.graph.nodes.length > 1) { d.graph.nodes.find(n => n.id === d.graph.root).root = true; page = board(body.querySelector(".here"), d.graph, ctx, n.name) }
}
