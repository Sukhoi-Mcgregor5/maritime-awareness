/* Satellite: a tab in the vessel file, a viewer for radar finds on the map, and the map layer. Pictures load straight from Microsoft Planetary Computer. */
export const title = "Satellite";
const PC = "https://planetarycomputer.microsoft.com/api", RADAR = "sentinel-1-grd", OPTICAL = "sentinel-2-l2a", STEPS = [400, 700, 1200, 2000, 3500, 6000, 10000];
const RESULT = { confirmed: ["Confirmed", "good"], absent: ["Not found", "crit"], unclear: ["Unclear", "warn"], cloud: ["Cloud", "ink3"] };
const credit = t => `Contains modified Copernicus Sentinel data ${new Date(t * 1000).getUTCFullYear()}, processed by ESA; via <a href="https://planetarycomputer.microsoft.com" target="_blank" rel="noopener noreferrer">Microsoft Planetary Computer</a>`;
const kind = p => p.collection === OPTICAL ? "Photo" : "Radar", M = 111320, dist = m => m < 1000 ? `${Math.round(m / 10) * 10} m` : `${(m / 1000).toFixed(1)} km`;
const day = t => new Date(t * 1000).toLocaleDateString("en-GB", { day: "numeric", month: "short", timeZone: "UTC" }), clock = t => new Date(t * 1000).toISOString().slice(11, 16) + "Z";
const ICON = { radar: `<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M3 13a10 10 0 0 1 10-10M3 13a6 6 0 0 1 6-6M3 13h.01"/></svg>`, optical: `<svg viewBox="0 0 16 16" aria-hidden="true"><rect x="2" y="4.5" width="12" height="8.5" rx="1.5"/><circle cx="8" cy="8.7" r="2.3"/><path d="M5.5 4.5l1-1.5h3l1 1.5"/></svg>` };

/* The sea is dark in both kinds of picture. Radar is shown as the square root of its amplitude and photographs with a gamma curve, so ships, wakes and swell are visible together. Nothing is added. */
function source(p, { lat, lon, half, px, w = 1 }) {
  const a = half / M, o = a * w / Math.cos(lat * Math.PI / 180), W = Math.round(px * w), n = x => x.toFixed(6);
  const look = p.collection === OPTICAL ? "assets=visual&asset_bidx=visual%7C1,2,3&color_formula=gamma+RGB+1.6,+saturation+1.2" : `assets=${p.bands?.[0] || "vv"}&asset_as_band=true&expression=sqrt(${p.bands?.[0] || "vv"})&rescale=4,30`;
  return `${PC}/data/v1/item/bbox/${n(lon - o)},${n(lat - a)},${n(lon + o)},${n(lat + a)}/${W}x${Math.round(px)}.png?collection=${p.collection}&item=${encodeURIComponent(p.scene)}&${look}&resampling=bilinear`;
}
const move = (c, east, north) => ({ lat: c.lat + north / M, lon: c.lon + east / M / Math.cos(c.lat * Math.PI / 180) });
const offset = (c, q) => [((q.lon - c.lon + 540) % 360 - 180) * M * Math.cos(c.lat * Math.PI / 180), (q.lat - c.lat) * M];

/* ---------------------------------------------------------------- viewer */
class Viewer {
  /* marks(): what to draw, in places and metres: {circle, hull, found, others, from} */
  constructor(el, ctx) {
    this.ctx = ctx; this.el = el; el.className = "view"; el.tabIndex = 0; el.setAttribute("role", "group");
    el.innerHTML = `<div class="pics"><div class="pic a"></div><div class="pic b" hidden></div></div><svg class="over" aria-hidden="true"></svg><div class="wait" hidden><i></i><span>Fetching picture</span></div><div class="fail" hidden role="alert"><p></p><button>Try again</button></div>
      <div class="cap"></div><div class="zoom"><button data-z="-1" aria-label="Zoom in">+</button><button data-z="1" aria-label="Zoom out">−</button><button data-home aria-label="Back to the expected position"><svg viewBox="0 0 16 16"><circle cx="8" cy="8" r="4.5"/><path d="M8 1v4M8 11v4M1 8h4M11 8h4"/></svg></button></div><button class="grip" hidden role="slider" aria-label="Divider between the two pictures" aria-valuemin="0" aria-valuemax="100"></button>`;
    this.q = s => el.querySelector(s); this.split = 50; this.step = 2; this.n = 0;
    el.addEventListener("click", e => { const b = e.target.closest("button"); if (!b) return; if (b.dataset.z) this.zoom(+b.dataset.z); else if ("home" in b.dataset) this.home(); else if (b.closest(".fail")) this.load() });
    el.addEventListener("keydown", e => {
      if (e.target.classList.contains("grip")) { const d = { ArrowLeft: -5, ArrowRight: 5 }[e.key]; if (d) { e.preventDefault(); e.stopPropagation(); this.divide(this.split + d) } return }
      if (e.target !== el) return; const h = STEPS[this.step] / 4, k = { ArrowLeft: [-h, 0], ArrowRight: [h, 0], ArrowUp: [0, h], ArrowDown: [0, -h] }[e.key];
      if (k) { e.preventDefault(); this.at = move(this.at, ...k); this.load(250) } else if (e.key === "+" || e.key === "=") this.zoom(-1); else if (e.key === "-") this.zoom(1); else if (e.key === "0") this.home() });
    el.addEventListener("wheel", e => { e.preventDefault(); if (Date.now() - (this.wheeled || 0) < 160 || Math.abs(e.deltaY) < 4) return; this.wheeled = Date.now(); this.zoom(e.deltaY > 0 ? 1 : -1) }, { passive: false });
    this.drag(); this.grip(); this.ro = new ResizeObserver(() => { if (this.pass && el.clientWidth) { this.place(); this.draw(); if (Math.abs(el.clientWidth - (this.width || 0)) > 40) this.load(200) } }); this.ro.observe(el);
    ctx.signal.addEventListener("abort", () => this.close(), { once: true });
  }
  close() { this.ro.disconnect(); clearTimeout(this.t); for (const i of this.el.querySelectorAll("img")) i.src = "data:," }
  /* a, b: passes. home: {lat, lon}. */
  show(a, home, marks, { step, b = null, keep } = {}) {
    this.pass = a; this.other = b; this.marks = marks; if (!keep) { this.base = home; this.at = { ...home }; if (step != null) this.step = step }
    this.q(".pic.b").hidden = this.q(".grip").hidden = !b; if (!keep) for (const p of this.el.querySelectorAll(".pic")) p.innerHTML = ""; if (b) this.divide(this.split); this.load();
  }
  home() { this.at = { ...this.base }; this.load() }
  zoom(d) { const s = Math.min(STEPS.length - 1, Math.max(0, this.step + d)); if (s !== this.step) { this.step = s; this.load(150) } }
  divide(v) { this.split = Math.min(98, Math.max(2, v)); this.el.style.setProperty("--split", this.split + "%"); this.q(".grip").setAttribute("aria-valuenow", Math.round(this.split)) }
  get scale() { return this.el.clientHeight / 2 / STEPS[this.step] }               // screen pixels per metre
  load(delay = 0) { this.place(); this.draw(); clearTimeout(this.t); this.t = setTimeout(() => this.fetch(), delay) }
  async fetch() {
    const run = ++this.n, el = this.el, H = el.clientHeight, W = el.clientWidth; if (!H || this.ctx.signal.aborted) return; this.width = W;
    /* no more pixels than the sensor has (10 m), so the browser smooths rather than the server blocks */ const half = STEPS[this.step], at = { ...this.at }, k = Math.min(2, devicePixelRatio || 1), px = Math.min(900, Math.round(H * k), Math.round(half * 2 / 6)), w = Math.min(W / H, 2048 / px); this.q(".wait").hidden = false; this.q(".fail").hidden = true;
    const one = (p, box) => new Promise((ok, no) => {
      const i = new Image(), t = setTimeout(() => { i.src = "data:,"; no(Error("The picture service is taking too long to answer.")) }, 45000); i.alt = ""; i.draggable = false; i.referrerPolicy = "no-referrer";
      i.onload = () => { clearTimeout(t); if (run === this.n) { i.at = at; i.half = half; i.w = w; box.append(i); this.place(); setTimeout(() => { while (box.childElementCount > 1 && box.lastChild === i) box.firstChild.remove() }, 260) } ok() };
      i.onerror = () => { clearTimeout(t); no(Error("This picture could not be loaded. The satellite archive may be busy, or the pass may not cover this place.")) }; i.src = source(p, { ...at, half, px, w }) });
    const r = await Promise.allSettled([one(this.pass, this.q(".pic.a")), ...(this.other ? [one(this.other, this.q(".pic.b"))] : [])]); if (run !== this.n || this.ctx.signal.aborted) return;
    this.q(".wait").hidden = true; const bad = r.find(x => x.status === "rejected"); if (bad) { this.q(".fail").hidden = false; this.q(".fail p").textContent = bad.reason.message }
  }
  /* Pictures already loaded stay in their true place while the next one is on its way. */
  place() { for (const i of this.el.querySelectorAll("img")) { if (!i.at) continue; const [x, y] = offset(this.at, i.at), s = this.scale, h = 2 * i.half * s, w = h * i.w; i.style.cssText = `width:${w}px;height:${h}px;left:${this.el.clientWidth / 2 + x * s - w / 2}px;top:${this.el.clientHeight / 2 - y * s - h / 2}px` } }
  draw() {
    const { esc } = this.ctx, W = this.el.clientWidth, H = this.el.clientHeight, s = this.scale, k = this.marks || {}, X = q => { const [x, y] = offset(this.at, q); return [W / 2 + x * s, H / 2 - y * s] }, f = v => v.toFixed(1); let g = "";
    const text = (x, y, t, c = "", a = "start") => `<text class="${c}" x="${f(x)}" y="${f(y)}" text-anchor="${a}">${esc(t)}</text>`;
    for (const o of k.others || []) { const [x, y] = X(o), r = Math.max(6, (o.length || 60) * s / 2 + 4); g += `<rect class="oth" x="${f(x - r)}" y="${f(y - r)}" width="${f(2 * r)}" height="${f(2 * r)}" rx="2"/>` }
    if (k.from) { const [a, b] = X(k.from), [x, y] = X(k.circle); if (Math.hypot(a - x, b - y) > 14) g += `<path class="sh" d="M${f(a)} ${f(b)}L${f(x)} ${f(y)}"/><circle class="shp" cx="${f(a)}" cy="${f(b)}" r="3"/>` }
    if (k.circle) { const [x, y] = X(k.circle), r = k.circle.r * s; g += `<circle class="cir" cx="${f(x)}" cy="${f(y)}" r="${f(r)}"/>`; if (!k.found) g += `<path class="crs" d="M${f(x - 9)} ${f(y)}h6m6 0h6M${f(x)} ${f(y - 9)}v6m0 6v6"/>`; if (r > 34 && r < H) g += text(x, Math.max(14, y - r - 6), "Search area", "lc", "middle") }
    if (k.hull && k.circle) { const [x, y] = X(k.circle), l = k.hull.l * s, b = (k.hull.b || k.hull.l / 6.5) * s; if (l > 10) g += `<path class="hul" transform="translate(${f(x)} ${f(y)}) rotate(${+k.hull.h || 0})" d="M0 ${f(-l / 2)}L${f(b / 2)} ${f(-l / 2 + b * .9)}V${f(l / 2)}H${f(-b / 2)}V${f(-l / 2 + b * .9)}Z"/>` }
    if (k.found) { const [x, y] = X(k.found), r = Math.max(13, k.found.length * s / 2 + 8), c = Math.min(9, r * .5), q = (sx, sy) => `M${f(x + sx * r)} ${f(y + sy * (r - c))}V${f(y + sy * r)}H${f(x + sx * (r - c))}`; g += `<path class="fnd ${k.found.tone || ""}" d="${q(-1, -1)}${q(1, -1)}${q(-1, 1)}${q(1, 1)}"/>`; const right = x < W - 150; g += text(right ? x + r + 7 : x - r - 7, y + 1, `about ${k.found.length} m`, "lf " + (k.found.tone || ""), right ? "start" : "end") }
    const nice = [50, 100, 200, 500, 1000, 2000, 5000].find(m => m * s > 54) || 5000, x0 = 12, y0 = H - 14; g += `<path class="bar" d="M${x0} ${y0 - 5}v5h${f(nice * s)}v-5"/>` + text(x0 + nice * s + 7, y0, nice < 1000 ? `${nice} m` : `${nice / 1000} km`, "lb");
    g += `<g transform="translate(20 24)"><path class="nth" d="M0-12L5 4L0 1L-5 4Z"/>${text(0, 17, "N", "lb", "middle")}</g>`;
    const v = this.q(".over"); v.setAttribute("viewBox", `0 0 ${W} ${H}`); v.innerHTML = g;
    const c = p => `${kind(p)}, ${this.ctx.utc(p.ts)}`; this.q(".cap").innerHTML = this.other ? `<span>${esc(c(this.pass))}</span><span class="r">${esc(c(this.other))}</span>` : `<span>${esc(c(this.pass))}</span>`;
    this.el.setAttribute("aria-label", `Satellite picture, ${c(this.pass)}. Arrow keys move, plus and minus zoom, 0 returns to the ship.`);
  }
  drag() {
    const el = this.el, P = new Map(); let gap = 0;
    el.addEventListener("pointerdown", e => { if (e.target.closest("button")) return; P.set(e.pointerId, [e.clientX, e.clientY]); el.setPointerCapture(e.pointerId); el.classList.add("held") });
    el.addEventListener("pointermove", e => { const p = P.get(e.pointerId); if (!p) return; const x = e.clientX, y = e.clientY;
      if (P.size === 1) { this.at = move(this.at, -(x - p[0]) / this.scale, (y - p[1]) / this.scale); this.moved = true; this.place(); this.draw() }
      P.set(e.pointerId, [x, y]); if (P.size === 2) { const [a, b] = [...P.values()], d = Math.hypot(a[0] - b[0], a[1] - b[1]); if (!gap) gap = d; else if (d > gap * 1.35) { gap = d; this.zoom(-1) } else if (d < gap / 1.35) { gap = d; this.zoom(1) } } });
    const up = e => { if (!P.delete(e.pointerId)) return; gap = 0; el.classList.remove("held"); if (this.moved) { this.moved = false; this.load(120) } }; el.addEventListener("pointerup", up); el.addEventListener("pointercancel", up);
  }
  grip() { const g = this.q(".grip"); g.addEventListener("pointerdown", e => { g.setPointerCapture(e.pointerId); e.preventDefault(); g.focus() }); g.addEventListener("pointermove", e => { if (g.hasPointerCapture(e.pointerId)) { const r = this.el.getBoundingClientRect(); this.divide((e.clientX - r.left) / r.width * 100) } }) }
}

/* Every recent picture of one place, for comparing. The ship may not have been there. */
async function history(place, ts, signal) {
  const iso = t => new Date(t * 1000).toISOString().slice(0, 19) + "Z", r = await fetch(`${PC}/stac/v1/search`, { method: "POST", signal, headers: { "Content-Type": "application/json" }, body: JSON.stringify({ collections: [RADAR, OPTICAL], intersects: { type: "Point", coordinates: [place.lon, place.lat] }, datetime: `${iso(ts - 21 * 86400)}/${iso(ts + 14 * 86400)}`, limit: 60, sortby: [{ field: "datetime", direction: "desc" }], fields: { include: ["id", "collection", "properties.datetime", "properties.eo:cloud_cover", "properties.sar:polarizations"], exclude: ["links", "assets", "geometry", "bbox"] } }) }).catch(e => { throw e.name === "AbortError" ? e : Error("The satellite catalogue could not be reached. Try again in a moment.") });
  if (!r.ok) throw Error("The satellite catalogue is not answering"); const seen = new Set();
  return (await r.json()).features.map(f => ({ scene: f.id, collection: f.collection, ts: Date.parse(f.properties.datetime) / 1000, cloud: f.properties["eo:cloud_cover"], bands: f.properties["sar:polarizations"]?.map(b => b.toLowerCase()) })).filter(p => { const k = p.collection + Math.round(p.ts / 90); return !(p.cloud > 60 || seen.has(k)) && seen.add(k) });
}

/* ---------------------------------------------------------------- vessel tab */
export async function render(el, v, ctx) {
  const { esc, utc, ago, row, signal } = ctx; let d; el.onclick = null;
  el.innerHTML = `<div class="view skeleton"></div><p class="dim sm load">Finding the satellite passes that covered this ship. This takes a few seconds.</p>`;
  try { d = await ctx.api(`/space/${v.mmsi}`) } catch (e) { if (signal.aborted) return; el.innerHTML = `<div class="empty"><b>Satellite passes could not be loaded.</b><p class="sm">${esc(e.message)}</p><button>Try again</button></div>`; el.querySelector("button").onclick = () => render(el, v, ctx); return }
  if (signal.aborted) return;
  const passes = d.passes, checks = new Map(d.checks.map(c => [c.scene, c]));
  for (const c of d.checks) if (!passes.some(p => p.scene === c.scene) && c.lat != null) passes.push({ ...c, usable: true, stored: true });          // earlier evidence whose pass is no longer listed
  passes.sort((a, b) => b.ts - a.ts);
  if (!passes.length) {
    el.innerHTML = `<div class="empty"><b>${d.error ? "Satellite passes are not available right now." : "No satellite pass to show."}</b><p class="sm">${esc(d.error || (d.unknown ? `${d.unknown} radar ${d.unknown === 1 ? "pass" : "passes"} went over its likely route in the last 14 days, but we did not hear the ship close enough to those times to know where to look.` : "In the last 14 days no Sentinel satellite photographed the places where we heard this ship. Coverage of the open ocean is sparse, so this is normal."))}</p>${d.error ? "<button data-again>Try again</button>" : ctx.can(1) ? `<button data-wide>Search the wider network</button><p class="dim sm">Asks the AIS archive for positions we did not hear ourselves, then checks the best pass.</p>` : ""}</div>`;
    const b = el.querySelector("button"); if (b) b.onclick = async () => {
      if ("again" in b.dataset) return render(el, v, ctx); b.disabled = true; b.textContent = "Searching, about 15 seconds";
      try { await ctx.api(`/space/${v.mmsi}/check`, { json: {} }); if (!signal.aborted) render(el, v, ctx) } catch (e) { if (!signal.aborted) { b.textContent = "Search the wider network"; b.disabled = false; el.querySelector(".empty p").textContent = e.message } } }; return;
  }
  const solid = p => ["confirmed", "absent"].includes(checks.get(p.scene)?.result), clear = p => p.usable && !p.edge && (p.cloud ?? 0) < 60;
  let cur = passes.find(solid) || passes.find(clear) || passes[0], sensor = "all", other = null, before = [], ticket = 0;
  el.innerHTML = `${d.error ? `<p class="note sm">${esc(d.error)}. Showing earlier results.</p>` : ""}<div class="say" aria-live="polite"></div><div class="v"></div>
    <div class="tools"><div class="kinds" role="group" aria-label="Kind of picture"><button data-s="all">All</button><button data-s="radar">Radar</button><button data-s="optical">Photo</button></div><button data-cmp aria-pressed="false">Compare</button><label class="lum"><span>Brightness</span><input type="range" min="60" max="260" value="100" aria-label="Display brightness"></label></div>
    <div class="cmp" hidden><label>Compare with<select></select></label></div><div class="strip" role="listbox" aria-label="Satellite passes, newest first"></div><div class="act"></div><dl class="kv facts"></dl><div class="log"></div><p class="dim sm credit"></p>`;
  const $ = s => el.querySelector(s), view = new Viewer($(".v"), ctx);
  const list = () => passes.filter(p => sensor === "all" || (p.collection === OPTICAL) === (sensor === "optical"));

  function strip() {
    for (const b of el.querySelectorAll("[data-s]")) { b.setAttribute("aria-pressed", b.dataset.s === sensor); b.disabled = b.dataset.s !== "all" && !passes.some(p => (p.collection === OPTICAL) === (b.dataset.s === "optical")) }
    $(".strip").innerHTML = list().map(p => {
      const c = checks.get(p.scene), r = c && RESULT[c.result], t = kind(p);
      return `<button role="option" data-p="${esc(p.scene)}" aria-selected="${p === cur}" tabindex="${p === cur ? 0 : -1}" title="${esc(`${t}, ${utc(p.ts)}${p.cloud == null ? "" : `, ${p.cloud}% cloud in the whole picture`}`)}"><span class="th">${p.usable && !(p.cloud > 90) ? `<img loading="lazy" alt="" referrerpolicy="no-referrer" src="${esc(source(p, { lat: p.lat, lon: p.lon, half: 900, px: 96 }))}">` : `<em>${p.usable ? "Cloud" : "Position unsure"}</em>`}${r ? `<i class="dot" style="background:var(--${r[1]})"></i>` : ""}</span><b>${ICON[p.collection === OPTICAL ? "optical" : "radar"]}${day(p.ts)}</b><small>${clock(p.ts)}</small><small>${p.cloud == null ? (p.collection === OPTICAL ? "Photo" : "Radar") : `${Math.round(p.cloud)}% cloud`}</small>${r ? `<small class="sr">${r[0]}</small>` : ""}</button>` }).join("") || `<p class="dim sm">No passes of this kind.</p>`;
    for (const i of $(".strip").querySelectorAll("img")) i.onerror = () => i.replaceWith(Object.assign(document.createElement("em"), { textContent: "No picture" }));
  }
  const place = p => ({ lat: p.lat, lon: p.lon });
  function marks() {
    const c = checks.get(cur.scene), x = c?.extra || {}, m = {};
    if (cur.tol_m) { m.circle = { ...place(cur), r: cur.tol_m }; if (cur.shift_m >= 60 && cur.ais) m.from = { lat: cur.ais[0], lon: cur.ais[1] } }
    if (!c && d.ship.length && cur.tol_m && cur.usable && cur.sog >= 3 && cur.cog != null) m.hull = { l: d.ship.length, b: d.ship.beam, h: cur.cog };      // a drifting or anchored ship points anywhere
    if (c?.lat != null) { m.found = { lat: c.lat, lon: c.lon, length: c.length_m, tone: c.result === "confirmed" ? "ok" : "odd" }; m.others = (x.objects || []).map(([lat, lon, length]) => ({ lat, lon, length })).filter(o => Math.hypot(...offset(o, c)) > 60) } else if (x.objects) m.others = x.objects.map(([lat, lon, length]) => ({ lat, lon, length }));
    return m;
  }
  function say() {
    const c = checks.get(cur.scene), r = c && RESULT[c.result];
    $(".say").innerHTML = r ? `<span class="res ${r[1]}">${r[0]}</span><p>${esc(c.note || "")}</p>` : `<span class="res none">Not measured</span><p>${cur.usable ? "The circle marks where the ship should be. Look for yourself, or let the detector measure this pass." + (cur.edge ? " This place is close to the edge of the pass, so the picture may be empty." : "") : "We did not hear the ship close enough to this moment to know where to look."}</p>`;
    $(".act").innerHTML = cur.stored ? "" : ctx.can(1) && cur.usable ? `<button class="${r ? "" : "primary"}" data-check>${r && !c.auto ? "Measure again" : "Measure this pass"}</button>` : ctx.can(1) ? "" : `<p class="dim sm">Measuring a pass needs the analyst role.</p>`;
  }
  function facts() {
    const c = checks.get(cur.scene), L = d.ship.length;
    $(".facts").innerHTML = row("Taken", `${utc(cur.ts)} (${ago(cur.ts)})`) + row("Satellite", esc(`${cur.platform || (cur.collection === OPTICAL ? "Sentinel-2" : "Sentinel-1")}, ${cur.collection === OPTICAL ? "photograph, 10 m per pixel" : "radar, about 20 m sharp, sees through cloud and at night"}`)) + row("Expected at", cur.tol_m ? esc(ctx.pos(cur.lat, cur.lon)) : null) + row("Based on", cur.why ? `${esc(cur.why)} <span class="tag estimated">estimated</span>` : null)
      + row("Known within", cur.err_m != null ? dist(cur.err_m) : null) + row("Radar offset", cur.shift_m >= 60 ? `${dist(cur.shift_m)}: a moving ship appears beside its true place on radar` : null) + row("Speed then", cur.sog != null ? `${cur.sog} kn` : null)
      + row("Length seen", c?.length_m ? `about ${c.length_m} m, give or take 60 m` : null) + row("Length reported", L ? `${Math.round(L)} m <span class="tag reported">reported</span>` : "Not reported");
    $(".credit").innerHTML = credit(cur.ts);
  }
  function log() { const h = [...checks.values()].sort((a, b) => b.ts - a.ts); $(".log").innerHTML = h.length ? `<h3>Results so far</h3>${h.slice(0, 12).map(c => `<button class="line" data-p="${esc(c.scene)}"><i class="dot" style="background:var(--${RESULT[c.result][1]})"></i><b>${RESULT[c.result][0]}</b><span>${c.sensor === "optical" ? "Photo" : "Radar"}${c.auto ? ", automatic watch" : ""}</span><time>${utc(c.ts)}</time></button>`).join("")}` : "" }
  function pick(p, keep) { cur = p; if (!keep) { other = null; $("[data-cmp]").setAttribute("aria-pressed", false); $(".cmp").hidden = true } strip(); say(); facts(); const need = Math.max(700, (p.tol_m || 0) * 1.25); view.show(p, place(p), marks(), { step: Math.max(0, STEPS.findIndex(s => s >= need)), b: other }); const s = $(".strip [aria-selected=true]"), box = $(".strip"); if (s) box.scrollLeft = s.offsetLeft - box.clientWidth / 2 + s.clientWidth / 2 }

  async function compare() {
    const b = $("[data-cmp]"); if (other || !$(".cmp").hidden) return pick(cur);
    b.setAttribute("aria-pressed", true); $(".cmp").hidden = false; const s = $(".cmp select"), t = ++ticket, at = cur; s.disabled = true; s.innerHTML = "<option>Finding other pictures of this place</option>";
    try { before = (await history(place(cur), cur.ts, signal)).filter(p => p.scene !== at.scene && Math.abs(p.ts - at.ts) > 1200) } catch (e) { if (!signal.aborted && t === ticket) s.innerHTML = `<option>${esc(e.message)}</option>`; return }
    if (signal.aborted || t !== ticket || cur !== at || $(".cmp").hidden) return; if (!before.length) return s.innerHTML = "<option>No other clear picture of this place</option>";
    s.disabled = false; s.innerHTML = before.map((p, i) => `<option value="${i}">${kind(p)}, ${utc(p.ts)}${p.cloud == null ? "" : `, ${Math.round(p.cloud)}% cloud`}</option>`).join(""); const same = before.findIndex(p => p.collection === cur.collection && p.ts < cur.ts); s.value = Math.max(0, same); s.onchange = () => { other = before[+s.value]; view.show(cur, place(cur), marks(), { b: other, keep: true }) }; s.onchange();
  }
  async function measure(b) {
    const at = cur; b.disabled = true; b.textContent = "Measuring, about 10 seconds";
    try { const r = await ctx.api(`/space/${v.mmsi}/check`, { json: { scene: at.scene } }); if (signal.aborted) return; checks.set(at.scene, r); if (cur === at) { strip(); say(); facts(); view.marks = marks(); view.draw() } log() }
    catch (e) { if (!signal.aborted) { ctx.toast(e.message); b.disabled = false; b.textContent = "Measure this pass" } }
  }
  el.onclick = e => {
    const b = e.target.closest("button"); if (!b) return;
    if (b.dataset.p) { const p = passes.find(p => p.scene === b.dataset.p); if (p) { if (!list().includes(p)) sensor = "all"; pick(p) } } else if (b.dataset.s) { sensor = b.dataset.s; const l = list(); l.includes(cur) || !l.length ? strip() : pick(l.find(clear) || l[0]) } else if ("cmp" in b.dataset) compare(); else if ("check" in b.dataset) measure(b);
  };
  $(".strip").onkeydown = e => { const l = list(), i = l.indexOf(cur), n = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: l.length - 1 }[e.key]; if (n != null && l[n]) { e.preventDefault(); pick(l[n]); $(".strip [aria-selected=true]")?.focus() } };
  $(".lum input").oninput = e => $(".view").style.setProperty("--lum", e.target.value / 100);
  pick(cur); log();
}

/* ---------------------------------------------------------------- map layer */
const TIP = { matched: "Seen on radar and heard on AIS", unseen: "On radar, no AIS received", possible: "On radar, no direct AIS match", nocover: "On radar, no AIS match. Our reception here is too thin to judge" };
export function init(ctx) {
  const { map, fc, feat, esc, utc } = ctx, css = k => getComputedStyle(document.documentElement).getPropertyValue(k).trim(); if (!map || map.getSource("space-radar")) return;
  map.addSource("space-radar", { type: "geojson", data: fc([]) }); const is = (...k) => ["in", ["get", "k"], ["literal", k]], S = { type: "circle", source: "space-radar" }, z = (...a) => ["interpolate", ["linear"], ["zoom"], ...a];
  map.addLayer({ id: "space-matched", ...S, minzoom: 7, filter: is("matched"), paint: { "circle-radius": z(7, 4, 12, 9), "circle-color": "transparent", "circle-stroke-color": css("--good"), "circle-stroke-width": 1, "circle-stroke-opacity": .55 } });
  map.addLayer({ id: "space-other", ...S, minzoom: 5, filter: is("nocover", "possible"), paint: { "circle-radius": z(5, 1.6, 12, 6), "circle-color": css("--ink2"), "circle-opacity": .3, "circle-stroke-color": css("--ink2"), "circle-stroke-width": 1, "circle-stroke-opacity": .75 } });
  map.addLayer({ id: "space-halo", ...S, filter: is("unseen"), paint: { "circle-radius": z(2, 7, 10, 17), "circle-color": css("--ser"), "circle-opacity": .16 } });
  map.addLayer({ id: "space-unseen", ...S, filter: is("unseen"), paint: { "circle-radius": z(2, 3, 10, 6), "circle-color": css("--ser"), "circle-stroke-color": "#0a0f14", "circle-stroke-width": 1.5 } });
  const load = async () => {
    if (document.hidden) return; let d; try { d = await ctx.api("/space/detections?hours=96") } catch (e) { return console.warn("space", e.message) }
    const last = {}; for (const s of d.scenes) if (s.status === "done") last[s.area] = Math.max(last[s.area] || 0, s.ts);      // one pass per area, or the same ship would show several times
    map.getSource("space-radar")?.setData(fc(d.items.filter(o => o.kind === "unseen" || o.ts > last[o.area] - 180).map((o, i) => feat(i + 1, o.lon, o.lat, { k: o.kind, m: o.mmsi || 0, t: o.ts, len: o.length_m, note: o.note || "", area: o.area,
      tip: `${o.name || (o.mmsi ? "MMSI " + o.mmsi : TIP[o.kind])}\n${o.mmsi ? TIP.matched + ", " : ""}about ${o.length_m} m long, ${utc(o.ts)}` }))));
  };
  load(); const timer = setInterval(load, 1800e3); ctx.signal.addEventListener("abort", () => clearInterval(timer));
  const pop = new ctx.maplibregl.Popup({ closeButton: false, closeOnClick: false, offset: 14, className: "hover" }), L = ["space-unseen", "space-other", "space-matched"];
  map.on("mousemove", L, e => { const f = e.features[0], [a, ...b] = String(f.properties.tip).split("\n"); map.getCanvas().style.cursor = "pointer"; pop.setLngLat(f.geometry.coordinates).setHTML(`<b>${esc(a)}</b><span>${esc(b.join(" "))}</span>`).addTo(map) });
  for (const l of L) map.on("mouseleave", l, () => { pop.remove(); map.getCanvas().style.cursor = "" });
  map.on("click", L, e => { if (e.defaultPrevented) return; e.preventDefault(); pop.remove(); const f = e.features[0], p = f.properties; p.m ? ctx.open(p.m, false) : spot({ ...p, lon: f.geometry.coordinates[0], lat: f.geometry.coordinates[1] }, ctx) });
}

/* A radar find with no ship to open: show its picture. */
export async function spot(o, ctx) {
  const { esc, utc, pos } = ctx, life = new AbortController();
  ctx.dialog(`<div class="m-space spot"><h2>${esc(TIP[o.k] || "Radar find")}</h2><p class="sm">About ${+o.len} m long (give or take 60 m) at ${esc(pos(o.lat, o.lon))}, ${esc(o.area || "")}, ${utc(o.t)}.</p><div class="v view skeleton"></div><p class="sm">${esc(o.note)}.</p>${o.k === "unseen" ? `<p class="sm dim">This is a lead, not a finding. Naval and government ships need not transmit, receivers have gaps, and barges and structures under tow carry no AIS.</p>` : ""}<p class="dim sm credit">${credit(o.t)}</p><div><button value="cancel" formnovalidate autofocus>Close</button></div></div>`);
  const box = document.querySelector("dialog[open] .m-space"), v = box?.querySelector(".v"); if (!v) return; box.closest("dialog").addEventListener("close", () => life.abort(), { once: true });
  try {
    const p = (await history(o, o.t, life.signal)).filter(p => p.collection === RADAR).sort((a, b) => Math.abs(a.ts - o.t) - Math.abs(b.ts - o.t))[0]; if (life.signal.aborted) return; if (!p || Math.abs(p.ts - o.t) > 120) throw Error("That pass is no longer in the archive");
    new Viewer(v, { ...ctx, signal: life.signal }).show(p, { lat: o.lat, lon: o.lon }, { found: { lat: o.lat, lon: o.lon, length: +o.len, tone: "odd" } }, { step: 2 });
  } catch (e) { if (!life.signal.aborted) { v.className = "v empty"; v.textContent = e.message || "The picture could not be loaded" } }
}
